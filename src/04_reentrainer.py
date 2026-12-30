"""Reprend les observations enregistrees dans Elasticsearch, reentraine, et publie le modele s'il est meilleur."""
import json, prep_spark as prep, modele_spark as M
from elasticsearch import Elasticsearch, helpers
from pyspark.ml import PipelineModel
from pyspark.sql import Row
from common import *
F = prep.F; log = journal("reentrainement", elastic=True); es = Elasticsearch(ES_URL, request_timeout=60)
es.indices.refresh(index="flux-5g")
obs = [h["_source"]["flux"] for h in helpers.scan(es, index="flux-5g", query={"query": {"term": {"verite_verifiee": True}}, "_source": ["flux"]}, size=2000)]
log.info("observations relues depuis Elasticsearch", extra={"champs": {"observations": len(obs)}})
spark = prep.session("reentrainement", **{"spark.cores.max": "2", "spark.executor.memory": "800m", "spark.driver.memory": "2g"})
base, _, test = prep.jeux(spark.read.parquet(str(TRAITE / "flux_spark")))
test = test.cache(); colonnes = NUM + CAT + ["attack_category"]
f = TRAITE / "observations.jsonl"; f.write_text("\n".join(json.dumps(o) for o in obs))
nouv = prep.features(spark.read.schema(prep.SCHEMA + ", fond boolean, utilisateur string").json(str(f)))
apprise = base.where(F.col("attack_category").isin(CLASSES_V1)).select(colonnes)
ens = apprise.unionByName(nouv.select(colonnes)).dropDuplicates().cache()
v = json.loads(M.POINTEUR.read_text())["version"]
avant = M.evaluer(PipelineModel.load(str(MODELES / f"v{v}")), test)
with chrono() as t: m = M.entrainer(ens)
apres = M.evaluer(m, test); gain_type = apres["detection_type_moy"] - avant["detection_type_moy"]; gain_f1 = apres["f1_macro"] - avant["f1_macro"]
# Publier si un des deux scores monte et que rien ne se degrade : le F1 par famille masque les types rares (XSS dans "web")
mieux = (gain_f1 > 0.002 or gain_type > 0.002) and gain_f1 > -0.005 and gain_type > -0.005 and apres["fausses_alarmes"] < 0.02
bilan = {"@timestamp": datetime.now(timezone.utc).isoformat(), "ancienne": f"v{v}", "nouvelle": f"v{v + 1}", "observations": len(obs),
         "taille_entrainement": ens.count(), "f1_avant": avant["f1_macro"], "f1_apres": apres["f1_macro"],
         "detection_avant": avant["detection"], "detection_apres": apres["detection"],
         "fausses_alarmes_avant": avant["fausses_alarmes"], "fausses_alarmes_apres": apres["fausses_alarmes"], "detection_type_avant": avant["detection_type_moy"], "detection_type_apres": apres["detection_type_moy"], "publie": mieux, "train_s": t.s}
if mieux: M.publier(m, v + 1, {"f1_macro": apres["f1_macro"]})
es.index(index="projet-modeles", document=bilan)
(RAPPORTS / f"reentrainement_v{v + 1}.json").write_text(json.dumps({**bilan, "avant": avant, "apres": apres}, indent=1))
log.info("modele publie" if mieux else "modele rejete : pas meilleur", extra={"champs": {k: x for k, x in bilan.items() if k != "@timestamp"}})
spark.stop()
