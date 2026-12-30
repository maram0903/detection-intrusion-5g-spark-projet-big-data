"""Pipeline MLlib servi en temps reel, avec versions : models/vN et models/courant.json."""
import json
from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.sql import functions as F
from common import *

POINTEUR = MODELES / "courant.json"


def etiqueter(df):
    y = F.create_map(*[F.lit(x) for i, c in enumerate(CLASSES) for x in (c, float(i))])[F.col("attack_category")]
    df = df.withColumn("label", y)
    n = {r.label: r["count"] for r in df.groupBy("label").count().collect()}
    poids = F.create_map(*[F.lit(x) for k, v in n.items() for x in (k, sum(n.values()) / len(n) / v)])
    return df.withColumn("poids", poids[F.col("label")])


def entrainer(df):
    return Pipeline(stages=[
        StringIndexer(inputCols=CAT, outputCols=[c + "_i" for c in CAT], handleInvalid="keep"),
        OneHotEncoder(inputCols=[c + "_i" for c in CAT], outputCols=[c + "_o" for c in CAT]),
        VectorAssembler(inputCols=NUM + [c + "_o" for c in CAT], outputCol="features"),
        RandomForestClassifier(labelCol="label", weightCol="poids", numTrees=40, maxDepth=14, minInstancesPerNode=2,
                               maxBins=64, seed=0)]).fit(etiqueter(df))


def evaluer(modele, test):
    from sklearn.metrics import f1_score, recall_score
    p = modele.transform(test).select("attack_category", "attack_type", "prediction").toPandas()
    y, q = p.attack_category, p.prediction.map(lambda i: CLASSES[int(i)])
    r = dict(zip(CLASSES, recall_score(y, q, labels=CLASSES, average=None).tolist()))
    det = {c: float((q[y == c] != "benign").mean()) for c in CLASSES}
    att = y != "benign"
    par_type = {t: float((q[att & (p.attack_type == t)] != "benign").mean()) for t in sorted(p.attack_type[att].unique())}
    return {"detection_par_type": par_type, "detection_type_moy": sum(par_type.values()) / len(par_type), "f1_macro": float(f1_score(y, q, average="macro")), "rappel": r, "signale": det,
            "detection": float((q[y != "benign"] != "benign").mean()), "fausses_alarmes": det["benign"]}


def publier(modele, version, infos):
    modele.write().overwrite().save(str(MODELES / f"v{version}"))
    tmp = POINTEUR.with_suffix(".tmp"); tmp.write_text(json.dumps({"version": version, **infos})); tmp.replace(POINTEUR)
