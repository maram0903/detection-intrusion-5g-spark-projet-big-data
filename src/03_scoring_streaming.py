"""Spark Structured Streaming : lit les nouveaux flux, predit, enregistre chaque observation dans Elasticsearch."""
import argparse, prep_spark as prep, modele_spark as M
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from common import *
F = prep.F; a = argparse.ArgumentParser(); a.add_argument("--minutes", type=float, default=0); a = a.parse_args()
log = journal("scoring", elastic=True)
spark = prep.session("scoring-streaming", **{"spark.cores.max": "2", "spark.executor.memory": "800m", "spark.driver.memory": "1g", "spark.sql.shuffle.partitions": "2"})
BRUTES = [c.split()[0] for c in prep.SCHEMA.replace("\n", " ").split(",")]
SCHEMA = prep.SCHEMA + ", fond boolean, utilisateur string, evenement string"
etat = {"version": None, "modele": None}


def ecrire(lignes):                                                    # execute sur les workers, une fois par partition
    from elasticsearch import Elasticsearch, helpers
    def docs():
        for r in lignes:
            d = json.loads(r.doc); yield {"_index": "flux-5g", "_id": r.id, "_source": d}
    helpers.bulk(Elasticsearch(ES_URL, request_timeout=30, retry_on_timeout=True, max_retries=3), docs(), chunk_size=500)


def lot(df, i):
    v = json.loads(M.POINTEUR.read_text())["version"]
    if v != etat["version"]:                                           # nouveau modele publie : on le charge a chaud
        etat.update(version=v, modele=PipelineModel.load(str(MODELES / f"v{v}")))
        log.info("modele charge", extra={"champs": {"version": v}})
    with chrono() as t:
        noms = F.array(*[F.lit(c) for c in CLASSES]); ports = F.create_map(*[F.lit(x) for kv in PORTS_APP.items() for x in kv])
        p = etat["modele"].transform(prep.features(df))
        p = (p.withColumn("prediction", noms[F.col("prediction").cast("int")])
              .withColumn("confiance", F.round(F.array_max(vector_to_array("probability")), 4))
              .withColumn("verite", F.when(F.col("fond"), "inconnue").otherwise(F.col("attack_category"))))
        p = p.withColumns({"est_attaque": F.col("prediction") != "benign", "verite_verifiee": ~F.col("fond"),
            "application": F.when(F.col("service").contains("quic"), "QUIC (HTTP/3)").when(F.col("proto") == "icmp", "Ping (ICMP)")
                            .otherwise(F.coalesce(ports[F.col("dst_port")], F.lit("Autre port"))),
            "correct": F.when(~F.col("fond"), F.col("prediction") == F.col("attack_category")),
            "attaque_manquee": F.when(~F.col("fond") & (F.col("attack_category") != "benign"), F.col("prediction") == "benign")})
        doc = F.to_json(F.struct(F.col("evenement").alias("@timestamp"), "utilisateur", "application", F.col("dst_ip").alias("ip_destination"),
            F.col("dst_port").alias("port_destination"), "proto", "service", F.col("duration").alias("duree_s"),
            F.col("src_ip_bytes").alias("octets_envoyes"), F.col("dst_ip_bytes").alias("octets_recus"),
            (F.col("src_ip_bytes") + F.col("dst_ip_bytes")).alias("octets_total"), "prediction", "confiance", "est_attaque", "verite",
            "verite_verifiee", "correct", "attaque_manquee", F.lit(f"v{v}").alias("modele"), F.struct(*BRUTES, "fond", "utilisateur").alias("flux")))
        s = p.select(F.concat_ws("-", "uid", F.xxhash64("evenement")).alias("id"), doc.alias("doc"), "est_attaque").cache()
        s.select("id", "doc").foreachPartition(ecrire); n = s.count(); att = s.where("est_attaque").count(); s.unpersist()
    log.info("lot traite", extra={"champs": {"lot": i, "flux": n, "alertes": att, "latence_s": round(t.s, 3), "version": v}})


(LIVE / "entree").mkdir(parents=True, exist_ok=True)
q = (spark.readStream.schema(SCHEMA).option("maxFilesPerTrigger", 10).json(str(LIVE / "entree")).writeStream
     .foreachBatch(lot).option("checkpointLocation", str(LIVE / "checkpoint")).trigger(processingTime="3 seconds").start())
q.awaitTermination(a.minutes * 60 + 30 if a.minutes else None); q.stop(); spark.stop()
