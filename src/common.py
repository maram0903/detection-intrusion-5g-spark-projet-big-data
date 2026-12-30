"""Constantes, features et journalisation partagees par toutes les etapes."""
import json, logging, os, time, zlib
from datetime import datetime, timezone
from pathlib import Path

RACINE = Path(__file__).resolve().parent.parent
BRUT = RACINE / "data/raw/Network_Dataset.csv"
TRAITE = RACINE / "data/processed"
LIVE = RACINE / "data/live" / os.environ.get("SESSION_LIVE", "defaut")   # un dossier par session de direct
MODELES = RACINE / "models"
RAPPORTS = RACINE / "reports"
ES_URL = os.environ.get("ES_URL", "http://localhost:9200")
SPARK_MASTER = os.environ.get("SPARK_MASTER", "local[*]")

VICTIME = "192.168.0.10"                                   # serveur attaque du banc d'essai
ABONNES = {"172.16.0.2": "UE-1", "172.16.0.3": "UE-2", "172.16.0.4": "UE-3"}
CLASSES = ["benign", "bruteforce", "ddos", "dos", "probe", "web"]
# Attaques deja presentes dans la version 1 (historique) du dataset ; les autres arrivent en version 2
CLASSES_V1 = ["benign", "ddos", "dos", "probe"]

VOLUMES = ["duration", "src_bytes", "dst_bytes", "missed_bytes", "src_pkts", "src_ip_bytes",
           "dst_pkts", "dst_ip_bytes", "http_trans_depth", "files_total_bytes"]
DRAPEAUX = ["is_GET_mthd", "http_status_error", "is_file_transfered"]
LETTRES = ["S", "h", "A", "D", "d", "F", "R", "r", "T"]    # evenements TCP de Zeek (champ history)
NUM = ["log_" + c for c in VOLUMES] + ["octets_par_pkt_src", "octets_par_pkt_dst", "ratio_pkts", "hist_len"] \
      + ["hist_" + c + ("_dst" if c.islower() else "") for c in LETTRES] + DRAPEAUX
CAT = ["proto", "service", "conn_state", "classe_port"]
# Cle de dedoublonnage : valeurs brutes (pas les log), pour eviter toute difference d'arrondi entre pandas et Spark
CLE_VECTEUR = VOLUMES + DRAPEAUX + [c for c in NUM if c.startswith("hist_")] + CAT + ["attack_category"]
# Exclus volontairement : uid, IP, port source et port exact (ils identifient le banc d'essai, pas l'attaque)

PORTS_APP = {80: "Web (HTTP)", 8080: "Web (HTTP)", 8000: "Web (HTTP)", 443: "Web sécurisé (HTTPS)", 53: "DNS",
             21: "FTP", 22: "SSH", 123: "NTP (heure)", 3478: "STUN (visio, VPN)", 5201: "iPerf (test débit)",
             5353: "Découverte locale", 1900: "Découverte locale", 5351: "Découverte locale"}


def cle_split(sport, dport, proto):
    """0-99, identique en pandas et en Spark (crc32) : une connexion reste d'un seul cote du split."""
    return zlib.crc32(f"{sport}-{dport}-{proto}".encode()) % 100


class JsonFormatter(logging.Formatter):
    def format(self, r):
        d = {"@timestamp": datetime.fromtimestamp(r.created, timezone.utc).isoformat(timespec="milliseconds"),
             "niveau": r.levelname, "composant": r.name, "message": r.getMessage()}
        d.update(getattr(r, "champs", {}))
        return json.dumps(d, ensure_ascii=False, default=str)


class ElasticHandler(logging.Handler):
    """Envoie chaque ligne de log dans l'index projet-logs. ES absent : le fichier local suffit."""
    def __init__(self):
        super().__init__()
        from elasticsearch import Elasticsearch
        self.es = Elasticsearch(ES_URL, request_timeout=5, max_retries=0)

    def emit(self, r):
        try:
            self.es.index(index="projet-logs", document=json.loads(self.format(r)))
        except Exception:
            self.handleError(r) if os.environ.get("DEBUG_LOG") else None


def journal(nom, elastic=False):
    log = logging.getLogger(nom)
    if not log.handlers:
        log.setLevel(logging.INFO); log.propagate = False
        (RACINE / "logs").mkdir(exist_ok=True)
        cibles = [logging.StreamHandler(), logging.FileHandler(RACINE / "logs/projet.jsonl")]
        if elastic:
            logging.getLogger("elastic_transport").setLevel(logging.ERROR)
            cibles.append(ElasticHandler())
        for h in cibles:
            h.setFormatter(JsonFormatter()); log.addHandler(h)
    return log


class chrono:
    def __enter__(self): self.t = time.perf_counter(); return self
    def __exit__(self, *a): self.s = time.perf_counter() - self.t
