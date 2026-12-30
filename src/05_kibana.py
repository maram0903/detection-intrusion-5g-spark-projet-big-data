"""Construit les deux dashboards Kibana (Lens) et les importe par l'API des objets sauvegardes."""
import json, os, requests, uuid
from common import RACINE
KB = os.environ.get("KIBANA_URL", "http://localhost:5601"); VUE = {"flux": "flux-5g", "logs": "projet-logs", "mod": "projet-modeles"}
OCTETS = {"id": "bytes", "params": {"decimals": 1}}; PCT = {"id": "percent", "params": {"decimals": 1}}
# Une couleur fixe par entite, la meme sur tous les graphiques (palette verifiee pour le daltonisme)
HUES = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
COULEURS = {"utilisateur": ["UE-1", "UE-2", "UE-3"], "prediction": ["dos", "ddos", "web", "bruteforce", "probe"], "modele": ["v1", "v2", "v3", "v4"],
    "application": ["Web sécurisé (HTTPS)", "Web (HTTP)", "DNS", "STUN (visio, VPN)", "Découverte locale", "QUIC (HTTP/3)", "NTP (heure)", "FTP"]}
def couleurs(champ): return {"paletteId": "default", "colorMode": {"type": "categorical"}, "specialAssignments": [{"rule": {"type": "other"}, "color": {"type": "colorCode", "colorCode": "#9c9c9c"}, "touched": True}],
    "assignments": [{"rule": {"type": "matchExactly", "values": [v]}, "color": {"type": "colorCode", "colorCode": c}, "touched": True} for v, c in zip(COULEURS[champ], HUES)]}
def nb(l="Flux", kql=None, fmt=None): return col("count", l, "___records___", kql, fmt)
def col(op, l, champ, kql=None, fmt=None, **p):
    c = {"operationType": op, "label": l, "customLabel": True, "dataType": "number", "isBucketed": False, "scale": "ratio", "sourceField": champ, "params": {**p}}
    if op == "count": c["params"]["emptyAsNull"] = False
    if fmt: c["params"]["format"] = fmt
    if kql: c["filter"] = {"language": "kuery", "query": kql}
    return c
def temps(): return {"operationType": "date_histogram", "label": "Heure", "customLabel": True, "dataType": "date", "isBucketed": True, "scale": "interval", "sourceField": "@timestamp", "params": {"interval": "auto", "includeEmptyRows": False, "dropPartials": False}}
def top(champ, l, n, tri=None, autre=False): return {"operationType": "terms", "label": l, "customLabel": True, "dataType": "string", "isBucketed": True, "scale": "ordinal", "sourceField": champ,
    "params": {"size": n, "orderBy": {"type": "column", "columnId": tri} if tri else {"type": "alphabetical"}, "orderDirection": "desc" if tri else "asc", "otherBucket": autre, "missingBucket": False}}
def taux(l, champ): return col("average", l, champ, fmt=PCT)      # champs runtime 0/1 : leur moyenne est un taux
def lens(titre, vue, type_, cols, viz, kql=""):
    return {"title": titre, "visualizationType": type_, "type": "lens", "references": [{"type": "index-pattern", "id": VUE[vue], "name": "indexpattern-datasource-layer-c"}],
        "state": {"datasourceStates": {"formBased": {"layers": {"c": {"columnOrder": list(cols), "columns": cols, "incompleteColumns": {}}}}}, "visualization": viz, "query": {"language": "kuery", "query": kql}, "filters": []}}
def kpi(t, vue, c, kql="", couleur="#ffffff", sous=""): return lens(t, vue, "lnsMetric", c if "m" in c else {"m": c}, {"layerId": "c", "layerType": "data", "metricAccessor": "m", "color": couleur, "subtitle": sous}, kql)
def xy(t, vue, forme, x, ys, kql="", serie=None, titre_y=""):
    cols = {"x": x, **({"s": serie} if serie else {}), **ys}
    lay = {"layerId": "c", "layerType": "data", "seriesType": forme, "xAccessor": "x", "accessors": list(ys), **({"splitAccessor": "s"} if serie else {}), **({"colorMapping": couleurs(serie["sourceField"])} if serie else {"yConfig": [{"forAccessor": y, "color": HUES[0]} for y in ys]})}
    return lens(t, vue, "lnsXY", cols, {"preferredSeriesType": forme, "layers": [lay], "legend": {"isVisible": bool(serie) or len(ys) > 1, "position": "right", "legendSize": "large"}, "valueLabels": "hide", "fittingFunction": "Linear", "yTitle": titre_y,
        "axisTitlesVisibilitySettings": {"x": False, "yLeft": bool(titre_y), "yRight": False}, "tickLabelsVisibilitySettings": {"x": True, "yLeft": True, "yRight": True}, "labelsOrientation": {"x": 0, "yLeft": 0, "yRight": 0}}, kql)
def table(t, vue, cols, kql="", n=10): return lens(t, vue, "lnsDatatable", cols, {"layerId": "c", "layerType": "data", "columns": [{"columnId": c} for c in cols], "paging": {"size": n, "enabled": True}, "rowHeight": "single"}, kql)
def dashboard(id_, titre, desc, panneaux):
    ps, refs = [], []
    for i, (v, x, y, w, h) in enumerate(panneaux):
        u = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"{id_}{i}")); refs += [{**r, "name": f"{u}:{r['name']}"} for r in v["references"]]
        ps.append({"version": "8.19.3", "type": "lens", "gridData": {"x": x, "y": y, "w": w, "h": h, "i": u}, "panelIndex": u, "embeddableConfig": {"attributes": v, "enhancements": {}}, "title": v["title"]})
    return {"type": "dashboard", "id": id_, "coreMigrationVersion": "8.8.0", "typeMigrationVersion": "10.2.0", "attributes": {"title": titre, "description": desc, "panelsJSON": json.dumps(ps), "optionsJSON": json.dumps({"useMargins": True, "hidePanelTitles": False}),
        "timeRestore": True, "timeFrom": "now-15m", "timeTo": "now", "refreshInterval": {"pause": False, "value": 5000}, "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"language": "kuery", "query": ""}, "filter": []})}}, "references": refs}
N = "est_attaque : false"; A = "est_attaque : true"; V = "verite_verifiee : true"
U = lambda tri=None: top("utilisateur", "Utilisateur", 5, tri); APP = lambda n=12, tri="y": top("application", "Application", n, tri); FAM = lambda: top("prediction", "Famille", 6, "y")
usage = dashboard("usage-utilisateurs", "5G : que font les utilisateurs ?", "Usage par abonne, en direct. Usage = flux juges normaux par le modele.", [
    (kpi("Utilisateurs actifs", "flux", col("unique_count", "Utilisateurs", "utilisateur")), 0, 0, 12, 6),
    (kpi("Flux analysés", "flux", nb()), 12, 0, 12, 6), (kpi("Volume échangé (usage normal)", "flux", col("sum", "Volume", "octets_total", fmt=OCTETS), N), 24, 0, 12, 6),
    (kpi("Flux jugés malveillants", "flux", taux("Part des flux", "taux_alerte")), 36, 0, 12, 6),
    (xy("Applications utilisées, par utilisateur (flux normaux)", "flux", "bar_horizontal_stacked", U(), {"y": nb()}, N, APP()), 0, 6, 24, 14),
    (xy("Volume par utilisateur dans le temps (flux normaux)", "flux", "line", temps(), {"y": col("sum", "Volume", "octets_total", fmt=OCTETS)}, N, U()), 24, 6, 24, 14),
    (table("Détail : application par utilisateur", "flux", {"u": U(), "a": top("application", "Application", 6, "y"), "y": nb(), "r": col("sum", "Reçu", "octets_recus", fmt=OCTETS), "e": col("sum", "Envoyé", "octets_envoyes", fmt=OCTETS)}, N, 10), 0, 20, 24, 15),
    (table("Destinations les plus contactées", "flux", {"i": top("ip_destination", "Destination", 10, "y"), "u": col("unique_count", "Utilisateurs", "utilisateur"), "y": nb(), "r": col("sum", "Reçu", "octets_recus", fmt=OCTETS)}, N, 10), 24, 20, 24, 15),
    (xy("Attaques détectées dans le temps, par famille", "flux", "bar_stacked", temps(), {"y": nb("Alertes")}, A, FAM()), 0, 35, 24, 13),
    (xy("Alertes par utilisateur et par famille", "flux", "bar_horizontal_stacked", U(), {"y": nb("Alertes")}, A, FAM()), 24, 35, 24, 13)])
modele = dashboard("supervision-modele", "5G : le modèle est-il fiable ?", "Qualite des predictions, reentrainement et journaux.", [
    (table("Qualité par version du modèle (flux vérifiés)", "flux", {"m": top("modele", "Modèle", 4), "a": taux("Attaques signalées", "taux_signale"), "c": taux("Famille correcte", "taux_correct"), "y": nb()}, V, 5), 0, 0, 24, 8),
    (kpi("Latence médiane d'un lot (s)", "logs", col("median", "Secondes", "latence_s", fmt={"id": "number", "params": {"decimals": 2}})), 24, 0, 12, 8),
    (kpi("Lots traités", "logs", nb("Lots", "message : \"lot traite\"")), 36, 0, 12, 8),
    (xy("Attaques manquées dans le temps, par version du modèle", "flux", "bar_stacked", temps(), {"y": nb("Attaques manquées")}, "attaque_manquee : true", top("modele", "Modèle", 4)), 0, 8, 24, 14),
    (xy("Latence de traitement par lot", "logs", "line", temps(), {"y": col("max", "Latence max (s)", "latence_s")}, titre_y="secondes"), 24, 8, 24, 14),
    (table("Vérité contre prédiction, par version", "flux", {"m": top("modele", "Modèle", 4), "v": top("verite", "Famille réelle", 6, "y"), "p": top("prediction", "Famille prédite", 3, "y"), "y": nb()}, V, 12), 0, 22, 24, 18),
    (table("Journal des événements", "logs", {"c": top("composant", "Composant", 6), "e": top("message", "Événement", 12, "y"), "y": nb("Nombre"), "d": {**col("max", "Dernier", "@timestamp"), "dataType": "date"}}, "", 12), 24, 22, 24, 18)])
vues = [{"type": "index-pattern", "id": i, "coreMigrationVersion": "8.8.0", "typeMigrationVersion": "8.0.0", "attributes": {"title": i, "name": i, "timeFieldName": "@timestamp"}, "references": []} for i in VUE.values()]
f = RACINE / "kibana/dashboards.ndjson"; f.write_text("\n".join(json.dumps(o, ensure_ascii=False) for o in vues + [usage, modele]) + "\n")
requests.post(f"{KB}/api/kibana/settings", headers={"kbn-xsrf": "x"}, json={"changes": {"format:number:defaultLocale": "fr"}})
r = requests.post(f"{KB}/api/saved_objects/_import?overwrite=true", headers={"kbn-xsrf": "x"}, files={"file": ("d.ndjson", f.read_bytes())}); print(r.status_code, r.text[:600])
