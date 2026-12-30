# ---
# jupyter:
#   kernelspec: {display_name: Python 3, language: python, name: python3}
# ---
# %% [markdown]
# # Partie 2 : le même travail avec Spark
# Mêmes règles de nettoyage, mêmes features et **même split** que la partie 1, avec l'API DataFrame et MLlib,
# sur un cluster Spark (1 maître, 2 workers de 2 cœurs).
# %%
import sys, json; sys.path.insert(0, "/app/src")
import pandas as pd, matplotlib.pyplot as plt
from common import *; import prep_spark as prep; from style import *
from pyspark.sql import functions as F
FIG = RAPPORTS / "figures"; log = journal("ml_spark"); R = {}
spark = prep.session("projet5g-partie2", **{"spark.driver.memory": "2g"}); sc = spark.sparkContext
print("Spark", spark.version, "| maître :", sc.master, "| tâches en parallèle :", sc.defaultParallelism)
# %% [markdown]
# ## 1. Rappel du cours : RDD et MapReduce
# Le *word count* du cours, appliqué à nos données : combien de flux par service ? `map` et `reduceByKey` s'exécutent sur les workers.
# %%
lignes = sc.textFile(str(BRUT)); entete = lignes.first()
services = (lignes.filter(lambda l: l != entete).map(lambda l: (l.split(",")[6], 1)).reduceByKey(lambda a, b: a + b))
print("partitions :", lignes.getNumPartitions()); print(services.takeOrdered(6, key=lambda kv: -kv[1])); print(services.toDebugString().decode())
# %% [markdown]
# `toDebugString` montre le **lignage** : si un worker tombe, Spark recalcule seulement les partitions perdues.
# ## 2. Traitement avec les DataFrames
# %%
with chrono() as t:
    df = prep.features(prep.nettoyer(prep.charger(spark))).cache(); n = df.count()
train, live, test = [d.cache() for d in prep.jeux(df)]
R["prep"] = {"secondes": t.s, "connexions": n, "fond": df.where("fond").count(), "train": train.count(), "live": live.count(), "test": test.count()}; R["prep"]
# %% [markdown]
# **Vérification :** pandas et Spark doivent produire exactement les mêmes données.
# %%
ref = pd.read_parquet(TRAITE / "flux_pandas.parquet"); import prep_pandas
a = [len(ref), int(ref.fond.sum())] + [len(x) for x in prep_pandas.jeux(ref)]
b = [R["prep"][k] for k in ["connexions", "fond", "train", "live", "test"]]
sp = df.agg(*[F.sum(c).alias(c) for c in NUM]).first().asDict(); ecart = max(abs(sp[c] - ref[c].sum()) / max(abs(ref[c].sum()), 1) for c in NUM)
R["identique"] = {"tailles_pandas": a, "tailles_spark": b, "ecart_relatif_max": float(ecart)}; print(R["identique"]); assert a == b and ecart < 1e-9
df.write.mode("overwrite").parquet(str(TRAITE / "flux_spark"))
# %% [markdown]
# ## 3. MLlib : mêmes algorithmes, mêmes métriques
# %%
from pyspark.ml import Pipeline; from pyspark.ml.feature import *
from pyspark.ml.classification import LogisticRegression, DecisionTreeClassifier, RandomForestClassifier, GBTClassifier
from sklearn.metrics import f1_score, accuracy_score
def etapes(label="attack_category", ordre=CLASSES):
    return [StringIndexer(inputCols=CAT, outputCols=[c + "_i" for c in CAT], handleInvalid="keep"),
        OneHotEncoder(inputCols=[c + "_i" for c in CAT], outputCols=[c + "_o" for c in CAT]),
        VectorAssembler(inputCols=NUM + [c + "_o" for c in CAT], outputCol="brut")]
def preparer(d):
    y = F.create_map(*[F.lit(x) for i, c in enumerate(CLASSES) for x in (c, float(i))])[F.col("attack_category")]
    d = d.withColumn("label", y); c = {r.label: r["count"] for r in d.groupBy("label").count().collect()}; tot = sum(c.values())
    return d.withColumn("poids", F.create_map(*[F.lit(x) for k, v in c.items() for x in (k, tot / len(c) / v)])[F.col("label")])
tr = preparer(train).cache(); te = preparer(test).cache()
K = dict(labelCol="label", featuresCol="brut", weightCol="poids")
MODELS = {"Régression logistique": [StandardScaler(inputCol="brut", outputCol="norm", withMean=True), LogisticRegression(labelCol="label", featuresCol="norm", weightCol="poids", maxIter=100)],
    "Arbre de décision": [DecisionTreeClassifier(maxDepth=15, minInstancesPerNode=5, maxBins=64, seed=0, **K)],
    "Random Forest": [RandomForestClassifier(numTrees=60, maxDepth=15, minInstancesPerNode=2, maxBins=64, seed=0, **K)]}
out = []; modeles = {}
for nom, m in MODELS.items():
    with chrono() as t: mod = Pipeline(stages=etapes() + m).fit(tr)
    with chrono() as t2: pr = mod.transform(te).select("label", "prediction").toPandas()
    f = pr.label == 0; modeles[nom] = mod
    out.append({"modele": nom, "exactitude": accuracy_score(pr.label, pr.prediction), "f1_macro": f1_score(pr.label, pr.prediction, average="macro"),
        "detection": float((pr[~f].prediction != 0).mean()), "fausses_alarmes": float((pr[f].prediction != 0).mean()), "train_s": t.s, "predict_s": t2.s})
    log.info("modele spark entraine", extra={"champs": out[-1]})
R["ml"] = out; sk = {x["modele"]: x for x in json.loads((RAPPORTS / "resultats_ml.json").read_text())["ml"]}
comp = pd.DataFrame(out).set_index("modele"); comp["f1_sklearn"] = [sk[n]["f1_macro"] for n in comp.index]; comp["train_s_sklearn"] = [sk[n]["train_s"] for n in comp.index]; comp.round(4)
# %%
fig, ax = plt.subplots(figsize=(7, 2.8)); y = range(len(comp))
for d, c, col, l in [(-.18, "f1_sklearn", BLEU, "scikit-learn"), (.18, "f1_macro", ORANGE, "Spark MLlib")]:
    ax.bar_label(ax.barh([i + d for i in y], comp[c], height=.32, color=col, label=l), fmt="%.3f", padding=4)
ax.set_yticks(y, comp.index); ax.invert_yaxis(); ax.set_xticks([]); ax.set_xlim(0, 1.12); ax.spines["bottom"].set_visible(False); ax.tick_params(length=0)
ax.legend(ncol=2, loc="upper left", bbox_to_anchor=(0, -.02)); ax.set_title("F1 macro : même données, deux moteurs"); fig.savefig(FIG / "spark_vs_sklearn.png"); plt.show()
(RAPPORTS / "resultats_spark.json").write_text(json.dumps(R, indent=1, ensure_ascii=False)); spark.stop()
# %% [markdown]
# Suite : `src/benchmark.py` mesure ce que Spark apporte quand le volume et le nombre de workers augmentent,
# puis la partie 3 l'utilise en temps réel.
