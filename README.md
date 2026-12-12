# SahlPay — Plateforme Big Data

Projet académique EMSI, Écosystème Big Data 2, 2026–2027. Preuve de concept de suivi des paiements mobiles P2M/P2P et de détection de structures inhabituelles dans un graphe de transactions simulées.

## Architecture

```mermaid
flowchart LR
 P\[producer.py] --> K\[Kafka : transactions]
 K --> S\[Spark Structured Streaming]
 S --> B\[MinIO Bronze : JSON]
 S --> V\[MinIO Silver : Parquet]
 S --> G\[MinIO Gold : Delta]
 V --> F\[GraphFrames / GraphX]
 F --> A\[Gold : anomalies et métriques]
```

## Environnement

|Composant|Version|
|-|-|
|Spark / PySpark|3.5.3|
|Scala|2.12|
|Java|17|
|Kafka KRaft|3.8.0|
|Delta Lake|3.2.0|
|GraphFrames|0.8.3-spark3.5-s\_2.12|
|Hadoop AWS|3.3.4|
|MinIO|2025.4.22-debian-12-r1|

Prérequis : Docker Desktop avec Compose, Git, Python 3 sur l'hôte et accès Internet pour les dépendances. Les deux workers disposent chacun de 2 cœurs et 2 Gio de mémoire.

## Lancement (PowerShell)

```powershell
git clone https://github.com/abbasimeriem12-wq/sahlpay-bigdata.git
cd sahlpay-bigdata
docker compose up -d --build
docker compose ps
python -m pip install kafka-python
python producer.py --mode file --n 50000
```

Le service `kafka-init` crée le topic à trois partitions ; son arrêt normal est attendu. Vérifier le topic :

```powershell
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic transactions
```

Interfaces : Spark Master http://localhost:8080 ; Jupyter http://localhost:8888 ; MinIO http://localhost:9001 ; Spark UI http://localhost:4040 (application active). Identifiants MinIO de démonstration : `minioadmin` / `minioadmin123`. Ne pas exposer cet environnement sans authentification sur Internet.

### Charger les données historiques

Dans la console MinIO, vérifier le bucket `lake` (le créer si nécessaire), puis téléverser `data/transactions\_history.jsonl` vers `bronze/history/` et `data/merchants.json` vers `bronze/reference/`. Les notebooks utilisent les URI `s3a://lake/...`.

## Exécution des six parties

|Notebook|Fonction|
|-|-|
|`01\_cluster.ipynb`|SparkSession, tests MinIO et Kafka|
|`02\_rdd.ipynb`|Agrégations RDD, top commerçants, lineage|
|`03\_dataframes.ipynb`|SQL, jointure, UDF, Catalyst, Parquet|
|`04\_streaming.ipynb`|Kafka, micro-batches, Bronze, watermark|
|`05\_pipeline.ipynb`|Silver, fenêtres, Delta Gold, reprise|
|`06\_graphframes.ipynb`|Motifs, degrés, comparaison GraphX, anomalies|

Exécuter les notebooks dans Jupyter, dans cet ordre. Arrêter les requêtes et les noyaux précédents pour libérer les ressources. Le dépôt contient aussi `05\_pipeline (1).ipynb`, une autre version de la partie 5 ; conserver les deux tant que leur comparaison n'est pas terminée.

Avant les parties 4 et 5, lancer dans un terminal séparé :

```powershell
python producer.py --mode kafka --rate 20 --bootstrap localhost:9094
```

Observer les sorties avec `docker logs -f jupyter --tail 80`. Attendre environ 20 à 25 minutes pour les premières fenêtres Gold closes. Pour tester la reprise, suivre le protocole du notebook 05 en conservant le même checkpoint.

### GraphX et GraphFrames

Arrêter les flux et le producteur. Redémarrer le noyau du notebook 06, exécuter les sections A et B (installation GraphFrames incluse). Par défaut, le graphe utilise Silver historique. À la section C, exécuter :

```powershell
docker cp graphx\\graphx\_analysis.scala jupyter:/home/work/graphx\_analysis.scala
docker exec jupyter bash -c "/opt/spark/bin/spark-shell --master spark://spark-master:7077 --total-executor-cores 2 --conf spark.ui.port=4050 -i /home/work/graphx\_analysis.scala < /dev/null" 2>\&1 | Tee-Object -FilePath graphx\_log.txt
Get-Content graphx\_log.txt | Select-Object -Last 70
```

Reprendre les sections D à G du notebook 06 après la fin de GraphX.

## Résultats enregistrés

* 50 000 événements historiques, 300 commerçants, 49 024 lignes nettoyées.
* Graphe : 2 338 sommets, 14 515 arêtes, aucune arête orpheline.
* Sous-graphe de transferts : 1 019 comptes, 4 358 arêtes ; degrés identiques dans les deux API.
* Six cas de référence retrouvés sur six (catégories pouvant se recouvrir), un faux positif selon la vérité terrain simulée.
* Reprise : aucun doublon de clé après redémarrage dans la sortie enregistrée ; la comparaison directe des offsets retourne False et reste à confirmer avec les checkpoints.

!\[Sous-graphe suspect](notebooks/graphe\_suspect.png)

Les motifs ne constituent pas une preuve de fraude. Les seuils sont expérimentaux et les données synthétiques. Les résultats ne garantissent pas les mêmes performances sur un autre environnement.

## Arrêt

Arrêter les requêtes Spark, puis le producteur avec Ctrl+C. Exécuter `docker compose down`. Ne pas supprimer les volumes si les données MinIO et checkpoints doivent être conservés. Kafka ne dispose pas d'un volume nommé dans la configuration actuelle : ne pas recréer le broker pour un test de reprise basé sur les anciens offsets.





\## Résultats expérimentaux



\- Cluster Spark Standalone : 2 workers actifs, 4 cœurs et 4 Gio de mémoire.

\- Batch : 50 000 événements historiques, 300 commerçants et 49 024 lignes nettoyées.

\- DataFrames : optimisation Catalyst, BroadcastHashJoin, AQE et stockage Parquet partitionné.

\- Streaming : topic Kafka à 3 partitions et production de 20 événements par seconde.

\- Pipeline Lakehouse : Bronze JSON, Silver Parquet et Gold Delta Lake.

\- Tolérance aux pannes : interruption de 120 secondes et reprise exacte des offsets sur les trois partitions, au micro-batch 427.

\- Graphes : 2 338 sommets et 14 515 arêtes.

\- GraphX et GraphFrames : degrés identiques pour les 1 019 comptes et 15 composantes connexes dans les deux API.

\- Détection de 7 cas suspects : 2 cycles de transferts, 2 comptes collecteurs, 1 appareil partagé et 2 petites composantes connexes.



\## Limites expérimentales



\- 28 330 clés (tx\_id, status) répétées dans l'historique Silver. La déduplication par watermark de 10 minutes ne garantit pas une unicité globale.

\- Certains micro-batches dépassent l'intervalle configuré de 30 secondes.

\- La reprise exacte sur checkpoint est validée pour le dernier test contrôlé. Les anciens offsets Kafka expirés ne sont pas récupérés.

\- Les anomalies détectées constituent des indicateurs de suspicion et non des preuves de fraude.



\## Livrables



\- \[Rapport final](report/Rapport\_final\_SahlPay.pdf)

\- \[Présentation de soutenance](report/Presentation\_SahlPay.pptx)

\- \[Captures expérimentales](report/screenshots/)



\## Auteurs



\*\*Meriem Abbasi \& Assia Elkhattat\*\*



EMSI — Écosystème Big Data 2 — 2026/2027

