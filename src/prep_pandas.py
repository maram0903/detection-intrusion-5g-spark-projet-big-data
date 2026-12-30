"""Traitement des donnees avec pandas."""
import numpy as np, pandas as pd
from common import *


def charger(chemin=BRUT):
    return pd.read_csv(chemin, low_memory=False)


def nettoyer(df):
    """1. un seul point de capture (cote abonne)  2. une ligne par connexion  3. doublons  4. statut de l'etiquette."""
    df = df[df.src_ip.isin(ABONNES)]
    # La jointure avec http.log repete une connexion autant de fois qu'elle porte de requetes HTTP
    var = ["http_trans_depth", "files_total_bytes"] + DRAPEAUX      # seules colonnes qui changent d'une requete a l'autre
    maxi = df.groupby("uid")[var].max()
    df = df.drop_duplicates("uid").drop(columns=var).join(maxi, on="uid")[list(df.columns)]
    df = df.sort_values("uid").drop_duplicates(subset=[c for c in df.columns if c != "uid"])   # garde le plus petit uid
    # Dans une capture d'attaque, un flux qui ne vise pas la victime est du trafic de fond : etiquette non fiable
    df["fond"] = (df.attack_category != "benign") & (df.dst_ip != VICTIME)
    df["utilisateur"] = df.src_ip.map(ABONNES)
    return df


def features(df):
    df = df.copy()
    for c in VOLUMES:
        df["log_" + c] = np.log1p(df[c])
    df["octets_par_pkt_src"] = df.src_ip_bytes / df.src_pkts.clip(lower=1)
    df["octets_par_pkt_dst"] = df.dst_ip_bytes / df.dst_pkts.clip(lower=1)
    df["ratio_pkts"] = df.src_pkts / (df.src_pkts + df.dst_pkts).clip(lower=1)
    h = df.history.where(df.history != "-", "")
    df["hist_len"] = h.str.len()
    for l in LETTRES:
        df["hist_" + l + ("_dst" if l.islower() else "")] = h.str.contains(l, regex=False).astype(int)
    df["service"] = df.service.replace("-", "inconnu").str.replace(",", "_", regex=False)
    df["classe_port"] = np.select([df.dst_port < 1024, df.dst_port < 49152], ["systeme", "enregistre"], "dynamique")
    df["part"] = [cle_split(*t) for t in zip(df.src_port, df.dst_port, df.proto)]
    return df


def jeux(df):
    """60 % entrainement, 20 % flux live, 20 % test final ; vecteurs identiques comptes une seule fois."""
    ok = df[~df.fond].sort_values("uid").drop_duplicates(subset=CLE_VECTEUR)
    return ok[ok.part < 60], ok[(ok.part >= 60) & (ok.part < 80)], ok[ok.part >= 80]
