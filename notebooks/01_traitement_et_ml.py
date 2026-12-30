# ---
# jupyter:
#   kernelspec: {display_name: Python 3, language: python, name: python3}
# ---
# %% [markdown]
# # Partie 1 : traitement des données et Machine Learning (pandas / scikit-learn)
# **Dataset :** NetsLab-5GORAN-IDD, détection d'intrusion dans un réseau 5G O-RAN. On utilise `Network_Dataset.csv`
# (une ligne = un flux réseau extrait par Zeek).
#
# **Question :** à partir des statistiques d'un flux, est-il normal ou est-ce une attaque, et de quelle famille ?
# %%
import sys, json, warnings; sys.path.insert(0, "/app/src"); warnings.filterwarnings("ignore")
import numpy as np, pandas as pd, matplotlib.pyplot as plt
from common import *; import prep_pandas as prep; from style import *
FIG = RAPPORTS / "figures"; log = journal("ml_pandas"); R = {}
with chrono() as t: brut = prep.charger()
print(brut.shape, f"lu en {t.s:.1f} s"); brut.head(3)
# %% [markdown]
# ## 1. Connaître les données
# %%
display(brut.groupby(["attack_category", "attack_type"]).size().rename("flux").to_frame())
print("Valeurs manquantes :", int(brut.isna().sum().sum()), "| service inconnu ('-') :", f"{(brut.service=='-').mean():.0%}")
# %% [markdown]
# ### Les types de données
# Le type informatique ne suffit pas : un port est un entier, mais le port 443 n'est pas « plus grand » que le port 80. On classe donc par **sens**.
# %%
TYPES = {"identifiant": ["uid", "src_ip", "dst_ip", "src_port", "dst_port"], "quantité": VOLUMES, "catégorie": ["proto", "service", "conn_state", "ip_proto"],
         "oui / non": DRAPEAUX, "texte codé": ["history"], "étiquette": ["attack_category", "attack_type", "traffic_type"]}
assert sorted(c for v in TYPES.values() for c in v) == sorted(brut.columns)
display(pd.DataFrame([{"colonne": c, "sens": t, "type pandas": str(brut[c].dtype), "valeurs distinctes": brut[c].nunique(), "exemple": brut[c].iloc[0]} for t, v in TYPES.items() for c in v]).set_index("colonne"))
brut[VOLUMES].describe(percentiles=[.5, .99]).T[["mean", "50%", "99%", "max"]].round(1)
# %% [markdown]
# La médiane et le maximum sont séparés par plusieurs ordres de grandeur : c'est ce qui justifie le logarithme plus bas.
#
# ## 2. Contrôle qualité : quatre pièges
# %%
tc = brut[brut.dst_ip == VICTIME]
copies = tc.groupby(["src_port", "dst_port", "proto", "attack_type"]).src_ip.nunique()
fond = (brut.attack_category != "benign") & (brut.dst_ip != VICTIME) & (brut.src_ip != VICTIME)
R["qualite"] = {"lignes_brutes": len(brut), "doublons_exacts": int(brut.duplicated().sum()),
    "doublons_hors_uid": int(brut.drop(columns="uid").duplicated().sum()),
    "pct_connexions_multi_capture": float((copies > 1).mean()),
    "lignes_attaque": int((brut.traffic_type == 1).sum()), "lignes_attaque_hors_victime": int(fond.sum()),
    "icmp_total": int((brut.attack_type == "icmp").sum()),
    "icmp_vraies": int(((brut.attack_type == "icmp") & (brut.proto == "icmp") & (brut.dst_ip == VICTIME)).sum())}
ex = tc[(tc.attack_type == "http_flood") & (tc.src_port == 34401)].sort_values("duration")
display(ex[["src_ip", "src_port", "dst_port", "duration", "src_bytes", "dst_bytes", "src_pkts"]].head(3))
R["qualite"]
# %% [markdown]
# 1. **Copies** : la même connexion est enregistrée à plusieurs points de capture (tableau ci-dessus : 3 lignes, 1 connexion).
#    Avec un split aléatoire, le modèle est testé sur des flux déjà vus.
# 2. **Étiquettes bruitées** : tout ce qui circule pendant une attaque est étiqueté « attaque », même le DNS ou l'heure (NTP).
# 3. **ICMP** : des milliers de lignes étiquetées, mais seulement quelques vrais flux ICMP vers la victime.
# 4. **Requêtes HTTP** : une connexion est répétée pour chaque requête qu'elle transporte.
#
# ## 3. Nettoyage et features
# On garde le point de capture côté abonnés (`172.16.0.x`), une ligne par connexion, et on met le trafic de fond à part.
# Les IP et les ports exacts sont exclus : ils identifient le banc d'essai, pas l'attaque.
# %%
with chrono() as t: df = prep.features(prep.nettoyer(brut)); train, live, test = prep.jeux(df)
R["prep"] = {"secondes": t.s, "connexions": len(df), "fond": int(df.fond.sum()), "train": len(train), "live": len(live), "test": len(test)}
assert not set(train.part) & set(test.part)
display(pd.concat({"train": train.attack_category.value_counts(), "live": live.attack_category.value_counts(), "test": test.attack_category.value_counts()}, axis=1))
TRAITE.mkdir(parents=True, exist_ok=True); df.to_parquet(TRAITE / "flux_pandas.parquet"); R["prep"]
# %% [markdown]
# ### Ce que le nettoyage change, en images
# %%
distincts = pd.concat([train, live, test])
etapes_ = {"Fichier d'origine": len(brut), "Point de capture côté abonnés": int(brut.src_ip.isin(ABONNES).sum()), "Une ligne par connexion": len(df),
           "Sans le trafic de fond": int((~df.fond).sum()), "Flux distincts": len(distincts)}
fig, ax = plt.subplots(figsize=(8, 2.8)); barres(ax, list(etapes_), list(etapes_.values()), "{:,.0f}", xlim=(0, len(brut) * 1.2)); ax.set_title("Lignes restantes après chaque étape"); fig.savefig(FIG / "nettoyage.png"); plt.show()
fig, axs = plt.subplots(1, 2, figsize=(10, 3), gridspec_kw={"wspace": .35})
for ax, d, t in [(axs[0], brut, "Avant nettoyage"), (axs[1], distincts, "Après nettoyage")]:
    v = d.attack_category.value_counts(normalize=True).reindex(["dos", "ddos", "web", "probe", "benign", "bruteforce"]); barres(ax, v.index, v.values, "{:.1%}", xlim=(0, .5)); ax.set_title(t)
fig.savefig(FIG / "familles.png"); plt.show()
fig, axs = plt.subplots(1, 2, figsize=(10, 2.8))
axs[0].hist(distincts.src_ip_bytes, bins=12, color=BLEU, rwidth=.92); axs[0].set_title("Octets envoyés, valeurs brutes")
axs[1].hist(distincts.log_src_ip_bytes, bins=12, color=BLEU, rwidth=.92); axs[1].set_title("Octets envoyés, après logarithme"); axs[0].set_ylabel("flux")
fig.savefig(FIG / "logarithme.png"); plt.show()
# %% [markdown]
# ## 4. Entraînement et comparaison
# Métrique principale : le **F1 macro**, qui donne le même poids à chaque famille. L'exactitude seule serait trompeuse.
# %%
from sklearn.compose import ColumnTransformer; from sklearn.preprocessing import OneHotEncoder, StandardScaler
from sklearn.pipeline import make_pipeline; from sklearn.metrics import *
from sklearn.naive_bayes import GaussianNB; from sklearn.linear_model import LogisticRegression
from sklearn.tree import DecisionTreeClassifier; from sklearn.ensemble import RandomForestClassifier
from sklearn.utils.class_weight import compute_sample_weight
from sklearn.model_selection import StratifiedGroupKFold
from xgboost import XGBClassifier; from lightgbm import LGBMClassifier
def pre(): return ColumnTransformer([("num", StandardScaler(), NUM), ("cat", OneHotEncoder(handle_unknown="ignore", sparse_output=False), CAT)]).set_output(transform="pandas")
MODELS = {"Naive Bayes": GaussianNB(), "Régression logistique": LogisticRegression(max_iter=300),
    "Arbre de décision": DecisionTreeClassifier(max_depth=15, min_samples_leaf=5, random_state=0),
    "Random Forest": RandomForestClassifier(100, max_depth=20, min_samples_leaf=2, n_jobs=4, random_state=0),
    "XGBoost": XGBClassifier(n_estimators=150, max_depth=7, learning_rate=.15, n_jobs=4, tree_method="hist", random_state=0),
    "LightGBM": LGBMClassifier(n_estimators=150, num_leaves=63, learning_rate=.08, n_jobs=4, verbose=-1, random_state=0)}
from sklearn.base import clone
from lightgbm import LGBMClassifier
def entrainer(m, X, y):
    p = make_pipeline(pre(), clone(m)); nom = p.steps[-1][0]
    return p.fit(X, y, **{nom + "__sample_weight": compute_sample_weight("balanced", y)})
code = {c: i for i, c in enumerate(CLASSES)}; ytr, yte = train.attack_category.map(code), test.attack_category.map(code)
lignes, fits = [], {}
for nom, m in MODELS.items():
    with chrono() as t: p = entrainer(m, train, ytr)
    with chrono() as t2: pr = p.predict(test)
    b, bt = (pr != 0), (yte != 0); fits[nom] = (p, pr)
    lignes.append({"modele": nom, "exactitude": accuracy_score(yte, pr), "f1_macro": f1_score(yte, pr, average="macro"),
        "detection": recall_score(bt, b), "fausses_alarmes": float(b[~bt].mean()), "train_s": t.s, "predict_s": t2.s})
    log.info("modele entraine", extra={"champs": lignes[-1]})
res = pd.DataFrame(lignes).set_index("modele").sort_values("f1_macro", ascending=False); R["ml"] = res.reset_index().to_dict("records"); res.round(4)
# %% [markdown]
# Validation croisée groupée par connexion, sur l'entraînement seul, pour vérifier que le classement est stable.
# %%
grp = train.src_port.astype(str) + "-" + train.dst_port.astype(str) + "-" + train.proto
cv = {n: [] for n in ["Arbre de décision", "Random Forest", "XGBoost", "LightGBM"]}
for a, b in StratifiedGroupKFold(3, shuffle=True, random_state=0).split(train, ytr, grp):
    for n in cv: cv[n].append(f1_score(ytr.iloc[b], entrainer(MODELS[n], train.iloc[a], ytr.iloc[a]).predict(train.iloc[b]), average="macro"))
R["cv"] = {n: [float(np.mean(v)), float(np.std(v))] for n, v in cv.items()}; R["cv"]
# %%
fig, ax = plt.subplots(figsize=(7, 3)); barres(ax, res.index, res.f1_macro, xlim=(0, 1.1)); ax.set_title("F1 macro sur le test, 6 familles"); fig.savefig(FIG / "ml_comparaison.png"); plt.show()
best = res.index[0]; p, pr = fits[best]; R["meilleur"] = best
print(best); print(classification_report(yte, pr, target_names=CLASSES, digits=3)); R["par_classe"] = classification_report(yte, pr, target_names=CLASSES, output_dict=True)
cm = confusion_matrix(yte, pr, normalize="true"); R["confusion"] = cm.tolist(); R["confusion_nombres"] = confusion_matrix(yte, pr).tolist()
display(pd.DataFrame(R["confusion_nombres"], index=pd.Index(CLASSES, name="réel"), columns=pd.Index(CLASSES, name="prédit")))
fig, ax = plt.subplots(figsize=(5.4, 4.4)); ax.imshow(cm, cmap="Blues", vmin=0, vmax=1.2); ax.set_xticks(range(6), CLASSES, rotation=30); ax.set_yticks(range(6), CLASSES); ax.tick_params(length=0)
for i in range(6):
    for j in range(6): ax.text(j, i, pct(cm[i, j]), ha="center", va="center", color="white" if cm[i, j] > .6 else "#191919")
ax.set_xlabel("famille prédite"); ax.set_ylabel("famille réelle"); ax.set_title(f"Matrice de confusion, {best}"); fig.savefig(FIG / "confusion.png"); plt.show()
# %% [markdown]
# **Comment la lire.** Une ligne = la vraie famille, une colonne = la réponse du modèle. La diagonale contient les bonnes réponses.
# Le **rappel** se lit sur une ligne (part des vrais `dos` retrouvés), la **précision** sur une colonne (part de vrais `dos` parmi les flux annoncés `dos`).
#
# ### Les matrices des 6 algorithmes
# %%
fig, axs = plt.subplots(2, 3, figsize=(13, 9.6))
for k, (ax, nom) in enumerate(zip(axs.flat, res.index)):
    c = confusion_matrix(yte, fits[nom][1], normalize="true"); R.setdefault("confusions", {})[nom] = c.tolist(); matrice(ax, c, CLASSES, nom, 8, y=k % 3 == 0)
fig.supxlabel("famille prédite"); fig.supylabel("famille réelle"); fig.tight_layout(h_pad=2.5); fig.savefig(FIG / "confusion_6_modeles.png"); plt.show()
# %% [markdown]
# ### La question de l'opérateur : attaque ou normal ?
# Les 6 familles sont ramenées à deux. Une **fausse alarme** (FP) fait perdre du temps, une **attaque manquée** (FN) est plus grave.
# %%
bin_ = []
for nom in res.index:
    vn, fp, fn_, vp = confusion_matrix(yte != 0, fits[nom][1] != 0).ravel()
    bin_.append({"modèle": nom, "VP attaques détectées": vp, "FN attaques manquées": fn_, "FP fausses alarmes": fp, "VN normaux reconnus": vn, "précision": vp / (vp + fp), "rappel": vp / (vp + fn_), "fausses alarmes": fp / (fp + vn)})
R["binaire"] = [{k: (v if isinstance(v, str) else float(v)) for k, v in x.items()} for x in bin_]; pd.DataFrame(bin_).set_index("modèle").round(4)
# %% [markdown]
# **Lecture.** Les confusions se concentrent entre `dos` et `ddos` : c'est logique, chaque flux d'un SYN flood est identique qu'il vienne
# d'un seul abonné ou de deux. Un flux isolé ne contient pas l'information « combien de sources ».
#
# ## 5. Le score est-il honnête ?
# ### 5.1 Ce que donnerait un traitement naïf
# %%
ech = brut.sample(300_000, random_state=0).copy(); Xn = ech[[c for c in ech.columns if c not in ("uid", "attack_category", "attack_type", "traffic_type")]].copy()
for c in Xn.select_dtypes(["object", "string"]): Xn[c] = Xn[c].astype("category").cat.codes
yn = ech.attack_category.map(code); m = np.random.default_rng(0).random(len(ech)) < .8
gb = clone(MODELS["LightGBM"]).fit(Xn[m], yn[m]); pn = gb.predict(Xn[~m]); fn = fond.loc[ech.index][~m].values
R["naif"] = {"f1_macro": f1_score(yn[~m], pn, average="macro"), "fond_dit_attaque": float((pn[fn] != 0).mean()),
             "f1_corrige_lightgbm": float(res.loc["LightGBM", "f1_macro"])}
R["fond_dit_attaque_corrige"] = float((p.predict(df[df.fond]) != 0).mean()); print(R["naif"], R["fond_dit_attaque_corrige"])
# %% [markdown]
# Le trafic de fond (DNS, NTP, HTTPS vers Internet) devrait être jugé normal. Le modèle corrigé ne l'a jamais vu à l'entraînement :
# c'est un contrôle indépendant de notre nettoyage.
#
# ### 5.2 Face à une attaque jamais vue
# On retire un type d'attaque de l'entraînement, puis on regarde si le modèle le signale quand même comme anormal.
# %%
R["jamais_vue"] = {}
for a in [x for x in train.attack_type.unique() if x != "benign" and (test.attack_type == x).sum() >= 30]:
    s = train[train.attack_type != a]; q = entrainer(MODELS["LightGBM"], s, (s.traffic_type == 1).astype(int))
    R["jamais_vue"][a] = float(q.predict(test[test.attack_type == a]).mean())
s = pd.Series(R["jamais_vue"]).sort_values(ascending=False); fig, ax = plt.subplots(figsize=(7, 3.6)); barres(ax, s.index, s.values, "{:.0%}", xlim=(0, 1.12))
ax.set_title("Attaques jamais vues : part détectée quand même"); fig.savefig(FIG / "jamais_vues.png"); plt.show()
# %%
RAPPORTS.mkdir(exist_ok=True); (RAPPORTS / "resultats_ml.json").write_text(json.dumps(R, indent=1, ensure_ascii=False)); log.info("partie 1 terminee", extra={"champs": {"meilleur": best}})
