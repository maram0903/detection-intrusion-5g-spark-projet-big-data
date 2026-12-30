"""Un point de mesure : python benchmark.py {pandas|spark} COPIES [COEURS]. Meme traitement, fichier brut lu COPIES fois."""
import sys, json
from common import *
moteur, k = sys.argv[1], int(sys.argv[2]); coeurs = sys.argv[3] if len(sys.argv) > 3 else None
if moteur == "pandas":
    import pandas as pd, prep_pandas as P, resource
    with chrono() as t:
        d = pd.concat([P.charger() for _ in range(k)]) if k > 1 else P.charger()
        P.features(P.nettoyer(d)).groupby(["utilisateur", "attack_category"]).src_bytes.sum()
    mem = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1e6
else:
    import prep_spark as P
    s = P.session("benchmark", **{"spark.cores.max": coeurs, "spark.executor.memory": "1500m", "spark.driver.memory": "1g"})
    s.range(1000).selectExpr("sum(id)").collect()                      # demarrage des workers hors mesure
    ex = s.sparkContext._jsc.sc().getExecutorMemoryStatus().size() - 1
    with chrono() as t:
        d = s.read.csv([str(BRUT)] * k, header=True, schema=P.SCHEMA)
        P.features(P.nettoyer(d)).groupBy("utilisateur", "attack_category").agg(P.F.sum("src_bytes"), P.F.sum("log_duration"), P.F.sum("hist_len")).collect()
    mem = None; moteur = f"spark {coeurs} coeurs ({ex} worker{'s' if ex > 1 else ''})"
r = {"moteur": moteur, "copies": k, "lignes_M": round(1.723817 * k, 1), "secondes": round(t.s, 1), "memoire_Go": mem and round(mem, 1)}
print("RESULTAT", json.dumps(r))
with open(RAPPORTS / "benchmark.jsonl", "a") as f: f.write(json.dumps(r) + "\n")
