"""Cree les index distribues : 3 shards + 1 replique, repartis sur les 3 noeuds."""
from elasticsearch import Elasticsearch
from common import *
es = Elasticsearch(ES_URL, request_timeout=60); k = {"type": "keyword"}; f = {"type": "float"}; l = {"type": "long"}; b = {"type": "boolean"}; d = {"type": "date"}
def creer(nom, shards, props):
    if not es.indices.exists(index=nom):
        es.indices.create(index=nom, settings={"number_of_shards": shards, "number_of_replicas": 1, "refresh_interval": "1s"}, mappings={"properties": props})
creer("flux-5g", 3, {"@timestamp": d, "utilisateur": k, "application": k, "ip_destination": k, "port_destination": {"type": "integer"},
    "proto": k, "service": k, "duree_s": f, "octets_envoyes": l, "octets_recus": l, "octets_total": l, "prediction": k, "confiance": f,
    "est_attaque": b, "verite": k, "verite_verifiee": b, "correct": b, "attaque_manquee": b, "modele": k, "flux": {"type": "object", "enabled": False}})
creer("projet-logs", 1, {"@timestamp": d, "niveau": k, "composant": k, "message": k, "latence_s": f, "flux": l, "alertes": l, "version": l, "lot": l,
    "f1_macro": f, "detection": f, "observations": l})
creer("projet-modeles", 1, {"@timestamp": d, "ancienne": k, "nouvelle": k, "publie": b, **{x: f for x in ["f1_avant", "f1_apres", "detection_avant", "detection_apres", "fausses_alarmes_avant", "fausses_alarmes_apres", "train_s"]}})
def drapeau(champ, si_vrai): return {"type": "double", "script": f"if (doc['{champ}'].size() > 0) emit(doc['{champ}'].value ? {si_vrai} : {1 - si_vrai})"}
es.indices.put_mapping(index="flux-5g", runtime={"taux_alerte": drapeau("est_attaque", 1), "taux_correct": drapeau("correct", 1), "taux_signale": drapeau("attaque_manquee", 0)})
print(es.cat.shards(index="flux-5g", h="index,shard,prirep,node,state", format="text"))
