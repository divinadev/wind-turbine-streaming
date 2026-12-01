# Supervision d'un parc éolien : MQTT → Kafka → Spark → MongoDB

Pipeline de données en quasi temps réel pour un parc de trois éoliennes (T101, T102, T103) : ingestion MQTT, acheminement par Kafka, nettoyage par Spark Structured Streaming, stockage long terme dans MongoDB, quatre indicateurs de performance et un tableau de bord de supervision.

Projet réalisé par NOMBO Abla Divine (TSAI, option Big Data, OFPPT CMC Nouaceur) dans le cadre du module M202 « Bases de données NoSQL ».

## 1. Architecture

```mermaid
flowchart LR
  subgraph N1["Nœud 1 : Ingestion"]
    G["Générateurs T101 / T102 / T103"] -->|"MQTT wind/turbine/data/#"| M["Mosquitto"]
    M --> B["bridge_mqtt_kafka.py"]
  end
  subgraph N2["Nœud 2 : Bus de messages et traitement"]
    K[("Kafka : topic wind.turbine.raw<br/>P0 = T101 · P1 = T102 · P2 = T103")]
    S["Spark Structured Streaming<br/>validation, nettoyage, checkpoints"]
    K --> S
  end
  subgraph N3["Nœud 3 : Stockage et restitution"]
    DB[("MongoDB wind_park<br/>measurements · latest · agg_minute · dead_letter")]
    Q["queries.py : 4 indicateurs"]
    D["Tableau de bord Streamlit"]
    DB --> Q
    DB --> D
  end
  B -->|"clé = turbine_id"| K
  S -->|"upsert, _id déterministe"| DB
```

Les éoliennes publient des messages JSON sur le broker Mosquitto (nœud 1). Un pont s'abonne à `wind/turbine/data/#` et republie chaque message **brut** dans Kafka, en affectant explicitement une partition par éolienne (T101 → 0, T102 → 1, T103 → 2). L'ordre des événements est ainsi garanti au sein d'une éolienne et la charge est répartie à parts égales entre les partitions.

Spark Structured Streaming (nœud 2) lit le topic, valide chaque message et le nettoie : les valeurs manquantes (`null`, `NaN`) deviennent `NULL`, les valeurs hors bornes sont neutralisées et marquées, les messages illisibles (JSON invalide, horodatage invalide, éolienne inconnue) sont routés vers une collection `dead_letter`. La progression est sauvegardée dans des checkpoints, ce qui permet de reprendre après une interruption.

MongoDB (nœud 3) conserve l'historique des mesures, la dernière mesure par éolienne, une agrégation par minute en temps événementiel et les rejets. Les écritures sont des upserts à `_id` déterministe (`turbine_id|horodatage|row`) : un message rejoué après une panne, ou reçu en double, n'est jamais compté deux fois. Les quatre indicateurs sont des pipelines d'agrégation sur la collection `measurements`, consommés par `queries.py` et par le tableau de bord.

Les trois nœuds sont des rôles logiques (processus ou conteneurs distincts) et non un cluster physique : un broker Kafka (réplication 1) et une instance MongoDB. Dans un déploiement réel : Kafka avec réplication 3 et MongoDB shardé sur `{turbine_id, ts}`.

## 2. Données source

| Élément | Constat (lu dans les générateurs fournis) | Hypothèse ou vérification |
|---|---|---|
| Structure | `turbine_id`, `# row`, `data.{# Date and time, Wind speed (m/s), Energy Export (kWh), Power (kW)}` | Schéma déclaré tel quel dans `src/cleaning.py` |
| Valeurs manquantes | Les générateurs émettent `null` (jamais `NaN`) : 8 % (T101), 5 % (T102), 2 % (T103) sur le vent, la puissance pouvant en plus être absente seule | Le parseur accepte également le littéral `NaN` |
| Horodatage | `datetime.now()` local, `YYYY-MM-DD HH:MM:SS.mmm`, sans fuseau | Traité comme heure naïve, stockée telle quelle |
| Énergie | `Energy Export (kWh)` = puissance × 0,25, bornée, **incrémentale par message** ; 0,0 si la puissance est absente ou négative | Pas de compteur cumulatif : la somme ne double-compte pas |
| Cadence | `time.sleep(1)` | Vérifiable : `python src/queries.py sampling` |
| `# row` | Compteur remis à zéro à chaque redémarrage d'un générateur | Non unique seul : la clé d'identité inclut l'horodatage |
| Vent nul | Impossible à la source (borné à ≥ 0,09 m/s) | Protégé quand même (voir indicateur 2) |
| Puissance négative | Possible (jusqu'à environ −18 kW) | Conservée et marquée `power_negative` ; énergie nulle |

Bornes de validation (choix d'ingénierie, `src/config.py`) : vent 0 à 60 m/s, puissance −50 à 2 500 kW, énergie 0 à 1 000 kWh par message.

**Remarque sur l'énergie.** Le champ `Energy Export` correspond à P × 0,25 h (15 minutes) alors que les messages sont émis toutes les secondes. Sommer ce champ (indicateurs 3 et 4) donne donc une quantité qui n'est pas homogène à l'énergie physique. Une variante, `E = Σ P·Δt / 3600` avec Δt = `SAMPLE_SECONDS`, est fournie : `python src/queries.py q3 --integrated` et un sélecteur dans le tableau de bord. Les indicateurs officiels utilisent le champ source, conformément à l'énoncé.

## 3. Choix techniques

- **Kafka** : journal persistant et rejouable, partitionné par éolienne, qui découple l'ingestion du traitement. Le volume (environ 3 messages/s) est très inférieur à ses capacités ; le choix illustre l'architecture cible.
- **Partition explicite** : avec trois clés seulement, le hachage par défaut de Kafka peut placer deux éoliennes sur la même partition et en laisser une vide. Le mapping explicite garantit une éolienne par partition.
- **Spark Structured Streaming** : schéma typé, checkpoints, watermark pour le temps événementiel. Le traitement est une fonction pure (`cleaning.transform`) réutilisée à l'identique en streaming et en test batch.
- **MongoDB plutôt que Cassandra** : volume modéré, et besoin d'agrégations riches (`$dateTrunc`, `$group`, `$facet`). Cassandra impose une modélisation par requête, sans agrégations natives, pour un gain nul à cette échelle. Un index composé `{turbine_id: 1, ts: -1}` sert à la fois les dernières mesures et l'historique par période.
- **Fiabilité** : les générateurs publient en QoS 0 (au plus une fois) ; la garantie de livraison commence donc à Kafka. De Kafka à MongoDB : traitement at-least-once, rendu sans doublon par l'upsert idempotent (effet exactly-once).
- **Données tardives** : `measurements` reçoit toutes les mesures et les requêtes agrègent sur le temps événementiel `ts`, donc restent exactes. L'agrégat `agg_minute` (watermark de 2 minutes) ignore ce qui arrive plus tard : c'est pourquoi les indicateurs lisent `measurements`.
- **Dernière mesure** : la collection `latest` n'est remplacée que si l'horodatage est plus récent ; un message tardif ne régresse pas l'état.

## 4. Modèle de données (base `wind_park`)

| Collection | Contenu | Clé / index |
|---|---|---|
| `measurements` | Une mesure nettoyée : `turbine_id`, `ts`, `row`, `wind_ms`, `power_kw`, `energy_kwh`, `flags[]`, `kafka{partition, offset}` | `_id = turbine_id\|horodatage\|row` ; index `{turbine_id, ts: -1}` |
| `latest` | Dernière mesure de chaque éolienne | `_id = turbine_id` |
| `agg_minute` | Somme et nombre de vitesses de vent, énergie, par éolienne et par minute | `_id = turbine_id\|minute` |
| `dead_letter` | Messages rejetés : motif, contenu brut, position Kafka | `_id = dl\|partition\|offset` |

Drapeaux de qualité (`flags`) : `wind_null`, `power_null`, `energy_null`, `wind_out_of_range`, `power_out_of_range`, `energy_out_of_range`, `power_negative`, `wind_zero`, `energy_imputed_zero` (énergie à 0,0 imposée par le générateur lorsque la puissance est absente).

## 5. Indicateurs

| # | Formule | Champs | Règles de nettoyage |
|---|---|---|---|
| 1 | Moyenne du vent par éolienne et par minute (m/s) | `wind_ms` | Valeurs `NULL` exclues |
| 2 | Moyenne de P / vent par éolienne et par minute (kW par m/s) | `power_kw`, `wind_ms` | Calculée seulement si vent > 0 et puissance ≥ 0 ; sinon exclue (jamais 0) |
| 3 | Somme de l'énergie par éolienne et par jour (kWh) | `energy_kwh` | `NULL` ignorés ; champ incrémental, donc addition sans double comptage |
| 4 | Somme de l'énergie depuis le début, par éolienne et pour le parc (kWh) | `energy_kwh` | Idem |

Requêtes MongoDB (équivalent mongosh ; implémentation : `src/queries.py`).

```javascript
// 1. Vitesse moyenne du vent par éolienne et par minute
db.measurements.aggregate([
  { $match: { wind_ms: { $ne: null } } },
  { $group: { _id: { turbine_id: "$turbine_id", minute: { $dateTrunc: { date: "$ts", unit: "minute" } } },
              avg_wind_ms: { $avg: "$wind_ms" }, n_valid: { $sum: 1 } } },
  { $sort: { "_id.turbine_id": 1, "_id.minute": 1 } } ])

// 2. Efficacité de production (kW par m/s) ; $divide n'est évalué que si vent > 0 et puissance >= 0
db.measurements.aggregate([
  { $group: { _id: { turbine_id: "$turbine_id", minute: { $dateTrunc: { date: "$ts", unit: "minute" } } },
              avg_eff: { $avg: { $cond: [ { $and: [ { $gt: ["$wind_ms", 0] }, { $gte: ["$power_kw", 0] } ] },
                                          { $divide: ["$power_kw", "$wind_ms"] }, null ] } } } } ])

// 3. Énergie quotidienne par éolienne
db.measurements.aggregate([
  { $group: { _id: { turbine_id: "$turbine_id", day: { $dateTrunc: { date: "$ts", unit: "day" } } },
              energy_kwh: { $sum: "$energy_kwh" } } },
  { $sort: { "_id.turbine_id": 1, "_id.day": 1 } } ])

// 4. Énergie totale exportée depuis le début (par éolienne et pour le parc)
db.measurements.aggregate([
  { $facet: {
      par_eolienne: [ { $group: { _id: "$turbine_id", total_kwh: { $sum: "$energy_kwh" } } }, { $sort: { _id: 1 } } ],
      parc:         [ { $group: { _id: null, total_kwh: { $sum: "$energy_kwh" } } } ] } } ])
```

## 6. Prérequis et installation

Environnement recommandé : Linux ou WSL2 (Ubuntu) avec Docker, Python 3.10+ et Java 8, 11 ou 17 (exigé par Spark 3.5).

```bash
sudo apt install -y openjdk-17-jre-headless
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
pip install "paho-mqtt<2"      # les générateurs fournis appellent mqtt.Client() sans version d'API (incompatible avec paho-mqtt 2.x)
docker compose up -d           # Mosquitto, Kafka, MongoDB
python src/create_topics.py    # topics à 3 partitions
python src/init_mongo.py       # index MongoDB
```

## 7. Exécution (données réelles)

Un terminal par commande :

```bash
python src/spark_streaming.py                                  # premier lancement : téléchargement du connecteur Kafka
python src/bridge_mqtt_kafka.py
python scripts_wind_turbine/Turibne_101_Data_Generator.py      # idem pour 102 et 103
python src/queries.py last                                     # dernières mesures
python src/queries.py q1 | q2 | q3 | q4 | anomalies | sampling
streamlit run dashboard/app.py                                 # tableau de bord : http://localhost:8501
```

## 8. Tableau de bord

`dashboard/app.py` (Streamlit, Plotly) lit MongoDB et présente : les dernières mesures par éolienne, trois indicateurs clés, les graphiques des quatre indicateurs (vent par minute, efficacité par minute, énergie quotidienne, énergie totale), et la qualité des données (anomalies par type, messages stockés, rejets). Filtres : éoliennes, période, mode de calcul de l'énergie, actualisation automatique toutes les 10 s. La base lue est celle de `MONGO_DB`.

## 9. Validation

**Tests automatisés** (`python -m pytest tests -q`) : 8 tests du nettoyage (null, `NaN`, vent nul, puissance négative, valeurs aberrantes, rejets, identité des messages) et un test de fumée du tableau de bord avec une couche de données simulée.

**Jeu simulé de bout en bout** : `src/inject_simulated.py` publie 26 013 messages déterministes (3 jours, 30 s de pas) dans un topic dédié, avec des cas limites : vent nul, `NaN` littéral, valeurs aberrantes, JSON invalide, éolienne inconnue, horodatage invalide, 50 doublons et 30 messages tardifs.

```bash
export KAFKA_TOPIC=wind.turbine.sim MONGO_DB=wind_sim CHECKPOINT_DIR=./checkpoints/sim SAMPLE_SECONDS=30
python src/init_mongo.py
python src/spark_streaming.py &
python src/inject_simulated.py
python src/queries.py q4        # à comparer aux valeurs ci-dessous
```

Reprise après incident : arrêter Spark, republier le jeu complet, puis relancer Spark avec le même checkpoint. Les totaux (2 934 986,76 kWh, 25 930 documents) restent inchangés grâce à l'upsert à identifiant déterministe. Les compteurs de `dead_letter` doublent (2 par motif) : les messages rejetés ont réellement été reçus deux fois, leur identifiant dépendant de leur position dans Kafka.

**Résultats de référence du jeu simulé.** Calculés hors MongoDB (Spark en mode batch et pandas, `python tests/reference_results.py`) : ce sont des résultats **simulés**, non des mesures, que l'exécution du pipeline doit reproduire exactement.

- 26 013 messages reçus, 3 rejetés (`invalid_json`, `unknown_turbine`, `invalid_timestamp`), 80 doublons ignorés, soit 25 930 documents.

| Éolienne | Vent moyen 27/11 (m/s) | 28/11 | 29/11 | Efficacité (kW/(m/s)) | Mesures valides / total |
|---|---|---|---|---|---|
| T101 | 6,034 | 5,948 | 6,036 | 90,08 | 6 595 / 8 645 |
| T102 | 6,394 | 6,354 | 6,398 | 89,96 | 7 024 / 8 644 |
| T103 | 6,155 | 6,307 | 6,186 | 89,57 | 7 413 / 8 641 |

Extrait de l'indicateur 1 (T101, 28/11 à partir de 12:00, par minute) : 1,688 (6 valeurs), 5,852 (2), 5,900 (2), 6,963 (1) m/s ; la première minute est abaissée par les cinq messages à vent nul injectés. L'efficacité avoisine 90 par construction (les générateurs calculent P ≈ vent × N(90, 25)) ; ce n'est pas un coefficient de puissance Cp.

| Éolienne | Énergie 27/11 (kWh) | 28/11 | 29/11 | Total (indicateur 4) |
|---|---|---|---|---|
| T101 | 299 876,90 | 296 386,45 | 296 945,94 | 893 209,29 |
| T102 | 341 964,63 | 336 096,33 | 331 514,51 | 1 009 575,47 |
| T103 | 339 043,81 | 353 161,10 | 339 997,09 | 1 032 202,00 |
| Parc | | | | 2 934 986,76 |

Variante par intégration (Δt = 30 s) : T101 ≈ 9 997 / 9 881 / 9 903 kWh par jour, soit les valeurs ci-dessus divisées par 30, sous le plafond théorique d'environ 49 680 kWh/jour (2,07 MW × 24 h).

## 10. Limites

- Déploiement mono-instance (Kafka RF = 1, MongoDB non shardé) : la distribution est logique.
- `foreachBatch` collecte les micro-lots côté pilote (`collect()`), acceptable au volume traité ; une écriture distribuée par connecteur serait nécessaire à grande échelle.
- Le fuseau horaire des horodatages n'est pas précisé par la source ; ils sont traités comme heure naïve.
- Les bornes de validation sont des choix d'ingénierie, ajustables dans `src/config.py`.
- Les résultats sur données réelles dépendent de la durée d'exécution des générateurs.

## 11. Structure du dépôt

```
.
├── docker-compose.yml            Mosquitto, Kafka (KRaft), MongoDB
├── requirements.txt
├── mosquitto/mosquitto.conf
├── scripts_wind_turbine/         générateurs de données fournis (T101, T102, T103)
├── src/
│   ├── config.py                 paramètres et bornes de validation
│   ├── create_topics.py          topics Kafka (3 partitions)
│   ├── init_mongo.py             index MongoDB
│   ├── bridge_mqtt_kafka.py      MQTT → Kafka (partition par éolienne)
│   ├── cleaning.py               validation et nettoyage (fonction pure)
│   ├── spark_streaming.py        Kafka → Spark → MongoDB
│   ├── queries.py                indicateurs, dernières mesures, qualité
│   └── inject_simulated.py       jeu de données simulé déterministe
├── dashboard/app.py              tableau de bord Streamlit
└── tests/                        tests unitaires, test du tableau de bord, résultats de référence
```
