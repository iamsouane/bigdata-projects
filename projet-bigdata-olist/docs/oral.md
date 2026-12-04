# Préparation de l'oral — binôme Serigne Ismaila SOUANE, Moussa NIANG

> Énoncé : « chaque membre doit pouvoir expliquer l'architecture et les choix ML ». Les deux membres révisent **toutes** les sections ; la répartition ci-dessous ne vaut que pour la prise de parole.

## 1. Déroulé proposé (≈ 15 min de présentation + démonstration)

| Temps | Qui | Contenu | Support |
|---|---|---|---|
| 0:00 | Souane | Problème, instant de prédiction, cible (6,77 % de retards), chaîne obligatoire | `rapport.md` § 0 (schéma), § 1 |
| 2:00 | Niang | Cluster Docker : 5 conteneurs, ressources, réseau, volumes, versions | § 2, captures 01, 02, 04, 05 |
| 4:00 | Souane | **Démo en direct** (voir § 2 ci-dessous) : Kafka → Streaming → Parquet | terminal + UI 8080 / 4040 |
| 8:00 | Niang | Préparation sans fuite, découpage avec embargo et purge, 3 modèles, choix (PR-AUC, seuil F2), coût FN / FP | § 4, figures 16-18, captures 19 |
| 11:00 | Souane | EMR : application autonome, S3, cluster éphémère, métriques identiques au local | § 5, captures 20-24 |
| 13:00 | Niang | Limites (dérive temporelle) et perspectives | § 6, figure 18 |

## 2. Démonstration en direct (option B : locale, gratuite ; EMR montré par les captures)

À préparer **avant** l'oral (5 min) : Docker Desktop lancé, navigateur fermé sauf les onglets utiles et applications lourdes fermés.
```bash
cd projet-bigdata-olist
./scripts/start.sh streaming                          # ~1 min ; ouvrir http://localhost:8080 (2 workers ALIVE)
PY=~/Developer/.venvs/bigdata/bin/python
$PY producer/create_topic.py --topic olist.orders.oral     # topic de démo (neuf : ne jamais rejouer dans olist.orders)
```
Pendant l'oral :
```bash
# Terminal 1 : le streaming lit le topic de démo et écrit dans des dossiers séparés
docker compose exec jupyter spark-submit /opt/workspace/streaming/stream_orders.py \
  --topic olist.orders.oral --lake data/lake_oral --checkpoints checkpoints_oral
# Terminal 2 : 2 000 événements à 100 msg/s (20 s), 1 % d'anomalies
$PY producer/producer.py --topic olist.orders.oral --max-events 2000 --rate 100 --anomaly-rate 0.01
$PY producer/check_topic.py --topic olist.orders.oral      # offsets par partition, 1 message lu par partition avec sa clé
```
À montrer : http://localhost:8080 (application RUNNING sur les 4 cœurs), http://localhost:4040 → onglet *Structured Streaming* (débit, durée des batchs), puis les fichiers Parquet créés dans `data/lake_oral/events/event_type=*/` et la quarantaine. **Reprise** : Ctrl-C sur le terminal 1, relancer la même commande → elle repart du dernier offset validé (`checkpoints_oral/events/offsets` et `commits`).
Après : `./scripts/stop.sh`. Pour rejouer la démo de zéro : supprimer `data/lake_oral/`, `checkpoints_oral/` et changer de nom de topic (le topic de démo de l'étape 2, olist.orders.demo, a déjà servi).

Plan de secours si la démo échoue : captures 10 à 15 (Kafka, streaming, reprise) et `docs/preuves/*.txt`.

## 3. Chiffres à connaître par cœur

| | |
|---|---|
| Commandes / labellisées / retards | 99 441 / 96 470 / **6,77 %** (1 pour 14) |
| Kafka | 4 partitions, clé `order_id`, 197 664 messages ; 195 737 valides, 1 449 en quarantaine, 478 doublons supprimés |
| Découpage | train 56 559 (6,05 %) · validation 13 579 (5,60 %) · test 18 645 (3,60 %) · scoring 2 196 ; embargo mars 2018 ; 323 purgées |
| Modèle retenu | LR sans régularisation, poids d'un retard 15,5, seuil 0,57 (max F2) |
| Validation | ROC-AUC 0,750 · PR-AUC 0,151 · recall 0,586 · precision 0,134 · 445 retards détectés / 760 |
| Test | ROC-AUC 0,624 · PR-AUC 0,063 (aléatoire 0,036) · 279 / 672 détectés, 5 574 fausses alertes |
| EMR | 7.14.0, 1 + 2 m5.xlarge, step 1 min 41 s, cluster 8 min 22 s, ≈ 0,10 $, `run_id=20261204-165010`, 699 alertes sur 2 196 |

## 4. Questions et réponses de référence (à reformuler avec vos mots)

### Étape 0 — Données et cible
**1. Pourquoi comparer des dates calendaires et pas des horodatages ?** La date estimée est toujours à 00:00:00 : une livraison le jour prévu à 14 h serait « en retard » en comparant les heures. On aurait 1 292 faux retards, et le modèle apprendrait une étiquette fausse.

**2. Quelle accuracy pour un modèle qui répond toujours « pas de retard » ?** 93,2 % sur toutes les commandes (96,4 % sur le test), avec un recall de 0. C'est pour ça qu'on regarde recall, F1/F2 et PR-AUC.

**3. Pourquoi la même version de Python et Spark dans Jupyter et les workers ? Pourquoi Spark 4.3 en local et 3.5 sur EMR ?** Le driver sérialise des fonctions Python et les envoie aux executors : avec des versions différentes, erreur « Python in worker has different version ». En local, Spark 4.3 a été imposé par la connexion (on a réutilisé le pyspark déjà présent sur le disque au lieu de télécharger 1,5 Go d'images) ; le code n'utilise que des API présentes en 3.5, et EMR réentraîne le modèle avec ses propres versions : les métriques identiques le prouvent.

### Étape 1 bis — Cluster Docker
**1. Pourquoi monter le dossier du projet au même chemin dans tous les conteneurs Spark ?**
Les executors écrivent eux-mêmes leurs fichiers (Parquet, checkpoints) et lisent les CSV avec le chemin que leur donne le driver. Sans dossier partagé au même chemin, chaque worker garderait sa part de la sortie dans son propre conteneur et le driver ne verrait pas les fichiers. En production, ce rôle est tenu par un stockage partagé (HDFS, S3).

**2. Que signifie « 4 tâches sur chaque worker » ? Comment Spark décide-t-il du parallélisme ?**
Le RDD avait 8 partitions, donc 8 tâches (1 tâche = 1 partition). Le cluster a 2 executors × 2 cœurs = 4 emplacements, donc 4 tâches simultanées : 2 vagues de 4. Le planificateur donne chaque tâche au premier emplacement libre ; ici le résultat est 4 par worker. Le « 8 » du parallélisme vient de `spark.default.parallelism` (réglé dans `spark-defaults.conf`), pas du nombre de cœurs.

**3. Pourquoi deux listeners Kafka (`kafka:9092` et `localhost:9094`) ?**
Un client se connecte à l'adresse d'amorçage, puis le broker lui répond avec son adresse *annoncée* (`advertised.listeners`) et le client se reconnecte dessus. Dans le réseau Docker, `kafka` se résout ; depuis le Mac, non : il faut `localhost:9094`, le port publié. Une seule adresse annoncée ne peut pas servir les deux. Le listener `CONTROLLER` (9093) sert au quorum KRaft.

### Étape 2 — Kafka et Structured Streaming
**1. D'où viennent les doublons, et qu'est-ce qui les arrête ?**
Du producteur : avec `acks=all` et `retries`, si l'accusé de réception du broker se perd, le producteur renvoie un message pourtant déjà écrit (garantie « au moins une fois »). Ils peuvent aussi venir d'une source qui réémet. Deux mécanismes : (a) l'`event_id` **déterministe** (`<order_id>-approved`) donne la même identité au renvoi ; (b) `dropDuplicatesWithinWatermark(event_id)` supprime en streaming les doublons arrivés dans les 10 min (478 supprimés). Au-delà du watermark, un `dropDuplicates(event_id)` en batch à l'étape 3 sert de filet. Côté Spark, le checkpoint + `_spark_metadata` évitent que Spark lui-même crée des doublons lors d'une reprise.

**2. Comment Spark sait-il quel batch refaire ?**
Le journal en deux temps du checkpoint : `offsets/N` est écrit **avant** d'exécuter le batch N (les plages d'offsets à lire), `commits/N` **après** sa réussite. Au redémarrage, s'il existe `offsets/18` sans `commits/18`, Spark rejoue le batch 18 avec exactement les mêmes plages d'offsets ; sinon il en planifie un nouveau à partir du dernier offset validé. Les fichiers écrits par le batch avorté ne figurent pas dans `_spark_metadata`, donc les lecteurs les ignorent. Sans le dossier `checkpoints/events`, Spark repartirait de `startingOffsets=earliest` : tout le topic serait relu et réécrit (environ 195 000 doublons dans le Parquet), et l'état du dédoublonnage serait perdu.

**3. Pourquoi un événement `order_delivered` séparé ? Quelles commandes sont « à scorer » ?**
Parce que le modèle prédit à l'instant `order_approved_at`. Si la date de livraison réelle voyageait dans l'événement de validation, on transporterait une information du futur, ce qui est une fuite potentielle : il suffirait d'une erreur de sélection de colonne pour l'utiliser comme feature. Avec deux événements, la séparation est structurelle : les features viennent **uniquement** d'`order_approved`, le label **uniquement** d'`order_delivered`, et on les relie par `order_id`. Commandes à scorer : les `order_approved` sans `order_delivered` (pas encore livrées, donc sans label connu). Attention : ce groupe contient aussi des commandes annulées ou indisponibles, qui ne seront jamais livrées ; la règle exacte sera fixée à l'étape 3.

### Étape 3a — Préparation des données
**1. Pourquoi le top 15 des catégories est-il calculé sur le train seulement ?**
Tout ce que la préparation « apprend » (liste de catégories, médianes d'imputation, moyennes de standardisation) est un paramètre du modèle. Le calculer sur toutes les données ferait entrer des informations de la validation et du test dans l'entraînement : une catégorie devenue fréquente seulement en été 2018 serait gardée parce qu'on a « vu » le futur. En production, au moment de l'entraînement, on ne connaît que le passé. Même règle pour l'`Imputer` et le `StandardScaler` en 3b : `fit` sur le train, `transform` partout.

**2. Que change `F.broadcast` sur la jointure avec la géolocalisation ?**
Une jointure normale (sort-merge) redistribue (*shuffle*) les deux tables par clé sur le réseau. Avec `broadcast`, la petite table (19 010 préfixes, quelques centaines de Ko) est copiée entière sur chaque executor, et la grande table est jointe sur place, sans shuffle. Adapté quand une table tient en mémoire (seuil automatique par défaut : 10 Mo, `spark.sql.autoBroadcastJoinThreshold`). Sur une table trop grosse, cela saturerait la mémoire des executors (512 Mo ici).

**3. Le test a 3,6 % de retards contre 6 % au train : effet sur la PR-AUC et la ROC-AUC ?**
La PR-AUC d'un classifieur aléatoire vaut le taux de positifs : 0,036 sur le test contre 0,056 en validation. La precision dépend directement de la proportion de positifs (moins de retards → plus de faux positifs pour un même seuil), donc la PR-AUC du test sera mécaniquement plus basse, même si le modèle est aussi bon. La ROC-AUC compare des taux calculés **à l'intérieur** de chaque classe (TPR, FPR) : elle est insensible à la proportion de positifs, mais elle paraît optimiste quand les négatifs dominent. C'est pourquoi on compare les modèles sur un même ensemble (validation) et on commente le test à part.

### Étape 3b — Modèles et évaluation
**1. Pourquoi un seuil de 0,57 et pas 0,5 ? Pourquoi le choisir sur la validation ?**
0,5 n'est le bon seuil que si les probabilités sont calibrées et que les deux erreurs coûtent pareil. Ici, aucune des deux conditions : les poids de classe (×15,5) font monter les probabilités (moyenne ≈ 0,45 alors que 6 % des commandes sont en retard), et on veut privilégier le recall (F2). On teste donc 99 seuils et on garde celui qui maximise F2. Le seuil est un **hyperparamètre** : le choisir sur le test reviendrait à régler le modèle sur les données censées mesurer sa performance future, et la mesure serait trop optimiste. Le test doit rester une donnée jamais vue.

**2. Coût d'une alerte vs d'un retard manqué ; pourquoi F2 ?**
Sur la validation, au seuil 0,57 : 445 retards détectés, 315 manqués, 2 889 fausses alertes. Une fausse alerte (FP) coûte une action préventive inutile : vérifier l'expédition, relancer le vendeur, envoyer un message au client. C'est peu cher et automatisable. Un retard manqué (FN) coûte un client mécontent, un avis négatif (les avis d'Olist chutent fortement en cas de retard), des contacts avec le service client, voire une annulation. Le FN coûte plus cher, donc on accepte plus de FP pour gagner du recall : F2 pondère le recall 2 fois plus que la precision (β = 2). Le prix : une precision de 13 %, soit environ 6,5 alertes pour un vrai retard. Acceptable si l'action déclenchée est bon marché.

**3. Pourquoi pas d'accuracy ?**
Avec 96,4 % de commandes à l'heure dans le test, un modèle qui répond toujours « à l'heure » obtient **96,4 % d'accuracy** (17 973 / 18 645) et ne détecte aucun retard (recall 0). Notre modèle a une accuracy plus faible (≈ 68 %, (279 + 12 399) / 18 645) alors qu'il est plus utile. L'accuracy est dominée par la classe majoritaire : elle récompense l'inaction. On regarde donc recall, precision, F1/F2 et PR-AUC de la classe « retard ».

### Étape 4 — EMR
**1. Pourquoi le premier cluster a-t-il été refusé en 40 s ?** Le rôle de service utilise la politique gérée `AmazonEMRServicePolicy_v2`, qui n'autorise EMR à créer ou modifier des ressources EC2 que si elles portent le tag `for-use-with-amazon-emr-managed-policies=true`. La console ajoute ce tag, pas la CLI. On a utilisé le sous-réseau et les groupes de sécurité déjà tagués et tagué le cluster. C'est le **moindre privilège** : même le service EMR ne peut toucher qu'aux ressources explicitement désignées. Coût de l'échec : 0, aucune instance n'avait démarré.

**2. Pourquoi les métriques EMR sont-elles identiques au local malgré Spark 3.5 / Python 3.11 ?** Mêmes données (le même `processed/`), même code (`ml/` envoyé par `--py-files`), même configuration (hyperparamètres et seuil dans `config_retenue.json`) et des algorithmes déterministes (LR par L-BFGS, quantiles approchés, indexation par fréquence). Ça prouve la **reproductibilité** et la portabilité du code. Ce qui l'aurait empêché : un découpage aléatoire sans graine, une préparation recalculée différemment (par exemple le top 15 sur toutes les données), un modèle non déterministe (RF, XGBoost sans graine fixe), ou une API absente de Spark 3.5.

**3. Différence entre une SCP et une politique IAM ?** Une politique IAM **accorde** des droits à un utilisateur ou un rôle d'un compte. Une SCP (*Service Control Policy*) est posée par une **AWS Organization** sur un compte membre : elle fixe un **plafond** de ce qui est possible dans ce compte. Un refus explicite dans une SCP l'emporte sur toute autorisation IAM, même l'administrateur ou le root du compte membre. Seul le compte de gestion de l'organisation peut la modifier : d'où le passage sur le compte personnel.

**4. Pourquoi un cluster éphémère ?** Le cluster lit le code et les données dans S3, écrit ses résultats dans S3, puis disparaît (`--auto-terminate`). On ne paie que la durée réelle (≈ 0,10 $), et rien n'est perdu puisque tout est dans S3. Le `run_id` dans chaque chemin et chaque prédiction permet de savoir quel run a produit quels résultats.

**5. Comment évitez-vous de mélanger test et production simulée ?** `processed/test/` (labellisé, sert aux métriques) et `processed/scoring/` (commandes sans livraison, sans label) sont deux préfixes distincts ; chaque prédiction porte `ensemble` et `run_id`. Les événements simulés (anomalies) ont été écartés dès le streaming (`source = historical`, rejets en quarantaine) et ne servent jamais à l'apprentissage.

## 5. Questions pièges probables
- *« Pourquoi ne pas avoir sur-échantillonné les retards ? »* L'énoncé interdit la duplication artificielle ; les poids de classe obtiennent le même effet sans créer de fausses observations.
- *« Votre modèle est-il bon ? »* Meilleur que le hasard (PR-AUC × 2,7 en validation, × 1,7 au test), mais faible : la plupart des causes de retard surviennent après la validation. Utile pour déclencher des actions bon marché, pas pour promettre une date.
- *« Pourquoi pas XGBoost, plus puissant ? »* Sur des données qui dérivent, il surapprend des particularités de 2017 (il se dégrade quand on augmente sa complexité) ; la LR généralise mieux ici et coûte moins à déployer.
- *« Le test a-t-il servi à quelque chose avant la fin ? »* Non : modèle, hyperparamètres et seuil ont été figés sur la validation ; le test a été évalué une seule fois, et l'analyse de dérive est seulement descriptive.
- *« Exactement une fois, vraiment ? »* Entre Kafka et le Parquet oui (checkpoint + journal `_spark_metadata`) ; entre le producteur et Kafka c'est « au moins une fois » (`acks=all` + `retries`), compensé par l'`event_id` déterministe et le dédoublonnage.
