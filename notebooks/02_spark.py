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
#
# ## 2. Les notions Big Data, observées sur nos données
# ### 2.1 Évaluation paresseuse : une transformation ne calcule rien
# %%
brut = prep.charger(spark); NB = {}
with chrono() as t1: par_service = brut.where("proto = 'tcp'").groupBy("service").count()      # transformations : Spark note le plan
with chrono() as t2: r = par_service.collect()                                                # action : le calcul part sur les workers
NB["paresseux"] = {"transformations_s": t1.s, "action_s": t2.s}; print(f"transformations : {t1.s:.2f} s | action : {t2.s:.2f} s")
# %% [markdown]
# ### 2.2 Le plan d'exécution et le shuffle
# `Exchange` est le **shuffle** : les lignes d'une même clé changent de worker. C'est l'étape chère, car elle passe par le réseau.
# Spark la réduit en comptant d'abord **sur place** (`partial_count`), comme le *combiner* de MapReduce. `ReadSchema` montre qu'il ne lit que les colonnes utiles.
# %%
par_service.explain()
# %% [markdown]
# ### 2.3 Partitions et déséquilibre (*data skew*)
# Une tâche traite une partition. Si une clé domine, un worker travaille pendant que les autres attendent.
# %%
def tailles(d): return sorted((x["count"] for x in d.groupBy(F.spark_partition_id().alias("p")).count().collect()), reverse=True)
NB["partitions"] = {"lecture": tailles(brut), "par_service": tailles(brut.repartition(8, "service")), "par_connexion": tailles(brut.repartition(8, "uid"))}
fig, axs = plt.subplots(1, 3, figsize=(12, 2.6), sharey=True)
for ax, (k, titre) in zip(axs, [("lecture", "À la lecture"), ("par_service", "Réparties par service"), ("par_connexion", "Réparties par connexion (uid)")]):
    v = NB["partitions"][k]; ax.bar(range(1, len(v) + 1), [x / 1e3 for x in v], color=BLEU); ax.set_title(titre); ax.set_xticks([]); ax.set_xlabel(f"{len(v)} partitions non vides")
axs[0].set_ylabel("milliers de lignes"); fig.savefig(FIG / "partitions.png"); plt.show(); NB["partitions"]
# %% [markdown]
# Le service inconnu (`-`) regroupe 67 % des lignes : répartir par service déséquilibre le travail. Notre nettoyage regroupe par connexion, bien mieux répartie.
#
# ### 2.4 Format de stockage : CSV contre Parquet
# Parquet range les données **par colonne** et les compresse. Pour lire une colonne, inutile de parcourir les 26.
# %%
pq = TRAITE / "brut_parquet"; brut.write.mode("overwrite").parquet(str(pq))
def somme(d): return d.agg(F.sum("src_ip_bytes")).first()[0]
somme(spark.read.parquet(str(pq)))                                                            # premier passage hors mesure
with chrono() as t1: a = somme(brut)
with chrono() as t2: b = somme(spark.read.parquet(str(pq)))
assert a == b; NB["format"] = {"csv_Mo": BRUT.stat().st_size / 1e6, "parquet_Mo": sum(f.stat().st_size for f in pq.glob("*.parquet")) / 1e6, "csv_s": t1.s, "parquet_s": t2.s}; NB["format"]
# %% [markdown]
# ### 2.5 Cache : garder en mémoire ce qui est relu
# %%
c = brut.select("src_ip", "attack_category", "src_ip_bytes")
def calcul(d): return d.groupBy("attack_category").agg(F.sum("src_ip_bytes")).collect()
with chrono() as t1: calcul(c)
c.cache().count()
with chrono() as t2: calcul(c)
c.unpersist(); NB["cache"] = {"sans_cache_s": t1.s, "avec_cache_s": t2.s}; NB["cache"]
# %% [markdown]
# ### 2.6 Spark SQL : la même puissance, en langage SQL
# %%
brut.createOrReplaceTempView("flux")
spark.sql("""SELECT attack_category AS famille, COUNT(*) AS flux, COUNT(DISTINCT src_ip) AS sources, ROUND(SUM(src_ip_bytes) / 1e9, 2) AS go_envoyes
             FROM flux GROUP BY attack_category ORDER BY flux DESC""").show()
R["notions"] = NB
# %% [markdown]
# | Notion du cours | Où la voir dans le projet |
# |---|---|
# | MapReduce, RDD, lignage | section 1 |
# | Shuffle, partitions, cache | section 2 |
# | Montée en charge (1 ou 2 workers, 1 à 16 fois le fichier) | `src/benchmark.py`, `reports/benchmark.jsonl` |
# | Traitement en continu, checkpoint | `src/03_scoring_streaming.py` |
# | Stockage distribué, shards et répliques | `src/00_index_elastic.py` |
#
# HDFS n'est pas utilisé : les conteneurs partagent le disque d'une seule machine. Sur plusieurs machines, il faudrait HDFS ou un stockage équivalent.
#
# ## 3. Traitement avec les DataFrames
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
# ## 4. MLlib : mêmes algorithmes, mêmes métriques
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
out = []; modeles = {}; confusions = {}
for nom, m in MODELS.items():
    with chrono() as t: mod = Pipeline(stages=etapes() + m).fit(tr)
    with chrono() as t2: pr = mod.transform(te).select("label", "prediction").toPandas()
    n = {(int(x.label), int(x.prediction)): x["count"] for x in mod.transform(te).groupBy("label", "prediction").count().collect()}   # matrice comptee par les workers
    confusions[nom] = [[n.get((i, j), 0) for j in range(len(CLASSES))] for i in range(len(CLASSES))]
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
# %% [markdown]
# ## 5. Matrices de confusion avec Spark
# Le comptage est lui-même distribué : `groupBy("label", "prediction").count()`. Seules les 36 cases reviennent au driver, pas les 41 429 flux.
# %%
import numpy as np
prop = {k: (np.array(v) / np.array(v).sum(axis=1, keepdims=True)) for k, v in confusions.items()}; R["confusions"] = confusions
fig, axs = plt.subplots(1, 3, figsize=(14, 5))
for k, (ax, (nom, c)) in enumerate(zip(axs, prop.items())): matrice(ax, c, CLASSES, nom, 8, y=k == 0)
axs[0].set_ylabel("famille réelle"); fig.supxlabel("famille prédite"); fig.tight_layout(); fig.savefig(FIG / "confusion_spark.png"); plt.show()
M = np.array(confusions["Random Forest"]); prec, rap = M.diagonal() / M.sum(axis=0), M.diagonal() / M.sum(axis=1)
print("Random Forest (Spark)"); display(pd.DataFrame({"précision": prec, "rappel": rap, "F1": 2 * prec * rap / (prec + rap), "flux de test": M.sum(axis=1)}, index=CLASSES).round(3))
# %% [markdown]
# ### Sans Spark et avec Spark : les mêmes erreurs ?
# %%
sk_cm = np.array(json.loads((RAPPORTS / "resultats_ml.json").read_text())["confusions"]["Random Forest"])
fig, axs = plt.subplots(1, 2, figsize=(10.5, 5)); matrice(axs[0], sk_cm, CLASSES, "Random Forest, scikit-learn"); matrice(axs[1], prop["Random Forest"], CLASSES, "Random Forest, Spark MLlib", y=False)
axs[0].set_ylabel("famille réelle"); fig.supxlabel("famille prédite"); fig.tight_layout(); fig.savefig(FIG / "confusion_sans_avec_spark.png"); plt.show()
R["ecart_confusion_max"] = float(abs(sk_cm - prop["Random Forest"]).max()); print(f"écart maximal entre deux cases : {100 * R['ecart_confusion_max']:.1f} points")
(RAPPORTS / "resultats_spark.json").write_text(json.dumps(R, indent=1, ensure_ascii=False)); spark.stop()
# %% [markdown]
# Suite : `src/benchmark.py` mesure ce que Spark apporte quand le volume et le nombre de workers augmentent,
# puis la partie 3 l'utilise en temps réel.
