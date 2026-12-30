"""Rejoue les flux de la part live (jamais vus a l'entrainement) comme si le reseau etait en direct."""
import argparse, itertools, pandas as pd, prep_pandas as prep
from common import *
a = argparse.ArgumentParser(); a.add_argument("--minutes", type=float, default=10); a.add_argument("--debit", type=int, default=80)
a.add_argument("--graine", type=int, default=0); a = a.parse_args()
log = journal("trafic_live", elastic=True); ENTREE = RACINE / "data/live_in"; TMP = RACINE / "data/live_tmp"
for x in (ENTREE, TMP): x.mkdir(parents=True, exist_ok=True)
d = pd.read_parquet(TRAITE / "flux_pandas.parquet"); d = d[(d.part >= 60) & (d.part < 80)]
d = d.drop(columns=[c for c in NUM + ["classe_port", "part"] if c not in DRAPEAUX]).sample(frac=1, random_state=a.graine)
normal, fond = d[d.attack_category == "benign"], d[d.fond]
attaques = {k: g for k, g in d[~d.fond & (d.attack_category != "benign")].groupby("attack_type") if len(g) >= 15}
PAS = 2; n = int(a.minutes * 60 / PAS); ordre = itertools.cycle(["http_flood", "syn", "ftp", "udp", "dir_bruteforce", "portscan_tcp", "ssh", "slowloris", "os_fingerprinting", "xss", "tcp_ack"])
def prendre(g, i, k): return g.iloc[[(i * k + j) % len(g) for j in range(k)]]
log.info("debut du trafic live", extra={"champs": {"debit_flux_s": a.debit}})
vague = None; debut = time.time()
for i in range(n):
    if i % 12 == 0: vague = next(ordre)                                # une nouvelle vague d'attaque toutes les 24 s
    k = a.debit * PAS; lot = [prendre(normal, i, int(k * .25)), prendre(fond, i, int(k * .45))]
    if i % 12 < 9: lot.append(prendre(attaques[vague], i, min(int(k * .30), len(attaques[vague]))))
    x = pd.concat(lot); x["evenement"] = datetime.now(timezone.utc).isoformat()
    f = f"{time.time_ns()}.json"; x.to_json(TMP / f, orient="records", lines=True, double_precision=15); (TMP / f).rename(ENTREE / f)   # depot atomique
    time.sleep(max(0, debut + (i + 1) * PAS - time.time()))
log.info("fin du trafic live", extra={"champs": {"lots": n}})
