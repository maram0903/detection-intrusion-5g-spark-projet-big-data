# Détection d'intrusion 5G en temps réel : Spark, Elasticsearch, Kibana

Une chaîne Big Data complète qui juge chaque flux d'un réseau 5G, montre ce que font les utilisateurs et **se réentraîne sur ses propres observations** sans arrêter le direct.

`Python` · `PySpark 4 / MLlib` · `Structured Streaming` · `Elasticsearch 8` · `Kibana` · `scikit-learn` · `XGBoost` · `LightGBM` · `Docker Compose`

![Dashboard Kibana : applications, volumes et alertes par utilisateur](reports/figures/kibana_usage.png)

## Résultats

| | |
|---|---|
| **0,985** de F1 macro | Random Forest, meilleur de 6 algorithmes, 0,4 % de fausses alarmes |
| **88 % → 4,7 %** | trafic de fond pris à tort pour une attaque, avant et après nettoyage des données |
| **0,52 → 0,98** de F1 macro | après réentraînement sur 7 912 observations relues dans Elasticsearch |
| **27,6 M de lignes en 43 s** | avec Spark ; pandas manque de mémoire dès 13,8 M (limite de 6 Go) |

Ces scores valent pour ce banc d'essai. Voir les [limites](#limites-à-connaître).

## Architecture

```mermaid
flowchart LR
    A[Dataset 5G<br>1,72 M de flux] --> B[Nettoyage<br>pandas et Spark]
    B --> C[Entraînement<br>MLlib]
    C --> D[Prédiction en direct<br>Spark Streaming]
    T[Trafic rejoué] --> D
    D --> E[(Elasticsearch<br>3 nœuds)]
    E --> F[Dashboards Kibana]
    E --> G[Réentraînement]
    G -->|nouveau modèle, sans arrêt| D
```

## Ce que Spark apporte

![pandas contre Spark selon le volume](reports/figures/benchmark.png)

- **Qualité identique** : mêmes 465 157 connexions après nettoyage, F1 de 0,983 à 0,984 selon l'exécution, contre 0,985 sans Spark.
- **Petit fichier** : Spark est plus lent (13 s contre 10 s).
- **Gros volume** : il continue quand pandas manque de mémoire.
- **Panne** : un worker coupé pendant le direct, et les prédictions continuent.

Le modèle fait presque les mêmes erreurs avec ou sans Spark. La seule confusion notable est DoS avec DDoS : un flux isolé ne dit pas combien de machines attaquent.

![Matrices de confusion sans et avec Spark](reports/figures/confusion_sans_avec_spark.png)

Une mesure par point, avec tous les conteneurs sur une machine de 4 cœurs.

Dataset : [NetsLab-5GORAN-IDD](https://www.kaggle.com/datasets/netslabdemo/netslab-5g-oran-idd) (CC BY 4.0, Civciss et al., IEEE GLOBECOM 2025), fichier `Network_Dataset.csv`. Il est téléchargé par le script, pas inclus dans le dépôt.

## Lancer le projet
Il faut Docker avec 12 Go de RAM alloués (8 Go minimum) et environ 15 Go de disque libre. Sous Ubuntu, installer Docker Engine puis ajouter son utilisateur au groupe `docker`. Sous Windows, lancer les commandes dans un terminal Ubuntu (WSL2).

```bash
git clone https://github.com/maram0903/detection-intrusion-5g-spark-projet-big-data.git
cd detection-intrusion-5g-spark-projet-big-data
```

| Étape | Commande | Durée indicative |
|---|---|---|
| 1. Télécharger les données, démarrer la pile, créer les dashboards | `./demo.sh installer` | 5 à 20 min selon la connexion |
| 2. Exécuter les notebooks et entraîner le modèle v1 | `./demo.sh notebooks` | environ 5 min |
| 3. Lancer le trafic en direct pendant 10 minutes | `./demo.sh live 10` | 10 min |
| 4. Dans un autre terminal, après 3 ou 4 minutes de direct : réentraîner | `./demo.sh reentrainer` | environ 1 min 30 |
| 5. Tout arrêter | `./demo.sh arreter` | |

- Kibana : http://localhost:5601/app/dashboards (rafraîchi toutes les 5 s)
- Jupyter : http://localhost:8888 (jeton `projet5g`)
- Spark : http://localhost:8080

### En cas de problème
| Symptôme | Solution |
|---|---|
| `Cannot connect to the Docker daemon` | Démarrer Docker Desktop et attendre qu'il soit prêt |
| `permission denied` sur `docker.sock` (Ubuntu) | `sudo usermod -aG docker $USER`, puis redémarrer la session |
| `docker: command not found` dans Ubuntu (WSL2) | Docker Desktop, Settings, Resources, WSL integration : activer Ubuntu |
| Un conteneur s'arrête avec le code 137 | Mémoire insuffisante : augmenter la RAM allouée à Docker |
| `port is already allocated` | Un autre programme utilise 5601, 8080, 8888, 9200 ou 4040 : le fermer |
| Dashboard vide | Vérifier que `./demo.sh live` tourne et choisir « 15 dernières minutes » dans Kibana |

## Contenu
| Fichier | Rôle | Étape du cours |
|---|---|---|
| `notebooks/01_traitement_et_ml.ipynb` | types de données, nettoyage, 6 algorithmes comparés, matrices de confusion | W2 |
| `notebooks/02_spark.ipynb` | RDD et MapReduce, évaluation paresseuse, shuffle, partitions, cache, Parquet, Spark SQL, MLlib, matrices de confusion | W3, W4 |
| `src/benchmark.py` | pandas contre Spark, 1 ou 2 workers | W4 |
| `src/00_index_elastic.py` | index à 3 shards + 1 réplique, sur 3 nœuds | W5, W6 |
| `src/02_trafic_live.py`, `src/03_scoring_streaming.py` | trafic rejoué en direct, prédiction par Spark Streaming | |
| `src/04_reentrainer.py` | relit les observations dans Elasticsearch et réentraîne | |
| `src/05_kibana.py` | crée les deux dashboards | W7 |

## Nettoyage
1. **Copies** : une connexion est enregistrée à plusieurs points de capture. On garde le côté abonnés, `172.16.0.x`.
2. **Étiquettes bruitées** : dans une capture d'attaque, tout est étiqueté « attaque ». Les flux qui ne visent pas la victime sont mis à part.
3. **Connexions répétées** : une ligne par requête HTTP dans le fichier, ramenée à une ligne par connexion.
4. **Colonnes exclues** : IP et ports exacts, qui identifient le banc d'essai. Une même connexion n'est jamais à la fois dans l'entraînement et dans le test.

## Réentraînement, version par version
| Modèle | Observations apprises | F1 macro | Attaques détectées | XSS détectés | Fausses alarmes |
|---|---|---|---|---|---|
| v1 | 0 | 0,524 | 69,7 % | non mesuré | 0,35 % |
| v2 | 7 912 | 0,984 | 99,85 % | 83 % | 0,46 % |
| v3 | 29 426 | 0,984 | 99,86 % | 94 % | 0,23 % |

Un premier essai de v3 a été rejeté, car le critère ne regardait que le F1 par famille. Le critère actuel regarde aussi la détection par type d'attaque.

![Suivi du modèle dans Kibana](reports/figures/kibana_modele.png)

## Limites à connaître
- Le trafic « live » est **rejoué** : ce sont de vrais flux du dataset (part de 20 % jamais apprise), avec l'heure du moment. Le fichier n'a pas d'horodatage.
- La « vérité » vient du dataset. En production, un analyste devrait la confirmer.
- Les nœuds Spark et Elasticsearch sont des conteneurs sur une seule machine. Pour plusieurs machines, il faut lancer les workers ailleurs en les pointant vers `spark://<ip-du-maitre>:7077`.
- `ICMP flood` ne contient presque aucun vrai flux d'attaque après nettoyage : ce type n'est pas évaluable.
- Elasticsearch tourne sans mot de passe, accessible seulement depuis la machine. À ne pas exposer.
- Les données radio (`Lower_Layer_Data.db`) ne sont pas utilisées : rien ne les relie aux flux réseau.
- Les types rares sont mal mesurés : 35 flux XSS et 4 flux d'injection SQL dans le test. Le modèle v3 détecte 94 % des XSS mais aucune des 4 injections SQL.
- Le jeu de test sert aussi à décider si un modèle est publié. Avec plus de données, il faudrait un jeu de validation séparé.
