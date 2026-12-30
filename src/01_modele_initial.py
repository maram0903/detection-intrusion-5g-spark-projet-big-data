"""Modele v1 : entraine seulement sur les familles de la version 1 du dataset (ni web, ni force brute)."""
import prep_spark as prep, modele_spark as M
from common import *
log = journal("modele_initial", elastic=True)
spark = prep.session("modele-initial")
train, _, test = prep.jeux(spark.read.parquet(str(TRAITE / "flux_spark")))
m = M.entrainer(train.where(prep.F.col("attack_category").isin(CLASSES_V1)))
e = M.evaluer(m, test); M.publier(m, 1, {"f1_macro": e["f1_macro"]})
(RAPPORTS / "modele_v1.json").write_text(json.dumps(e, indent=1))
log.info("modele v1 publie", extra={"champs": {"version": 1, "f1_macro": e["f1_macro"], "detection": e["detection"]}})
spark.stop()
