# Comprendre et défendre le projet

## Le projet en 30 secondes
Les capteurs des camions envoient leurs mesures dans **Kafka**. **Spark Structured Streaming** nettoie les événements,
calcule une moyenne glissante et regroupe les épisodes de porte ouverte ou de température hors plage en **fenêtres de
session**. Les alertes sont publiées dans PostgreSQL, le topic Kafka `alerts` et Parquet pour Databricks.

## Les notions à maîtriser
1. **Event time** — les calculs utilisent l'heure de la mesure (`event_time`), pas son heure d'arrivée.
2. **Watermark de 2 min** — Spark accepte les événements retardés dans cette limite, puis peut purger l'état. Une session
   devient finale après son intervalle d'inactivité de 30 s et le watermark. Le watermark avance avec les événements :
   si tous les producteurs s'arrêtent, une session peut attendre avant d'être finalisée.
3. **Fenêtres de session** — deux mesures du même camion et du même type d'anomalie appartiennent à la même session si
   l'écart entre elles reste inférieur à 30 s. La durée d'alerte est `dernière mesure - première mesure`.
4. **Mode de sortie** — Spark 3.5.3 ne supporte pas `update` pour les agrégations `session_window`. Le pipeline utilise
   donc `append` : chaque alerte finale est émise une fois après les 30 s d'inactivité et le watermark. Les fenêtres
   glissantes classiques restent en `update`.
5. **Reprise et sinks** — Kafka source + checkpoints restaurent les offsets et l'état Spark. PostgreSQL utilise
   `ON CONFLICT`; les messages Kafka utilisent l'identifiant d'alerte comme clé. Les écritures `foreachBatch` sont
   rejouables, mais les différents sinks ne partagent pas de transaction distribuée : Kafka peut donc recevoir un
   doublon après une panne, que les consommateurs peuvent dédupliquer avec cette clé.
6. **État en SQL** — les sessions sont l'opération avec état. L'exposition cumulée est la somme SQL des durées des
   sessions hors plage; `v_stale_vehicles` signale une dernière mesure absente ou trop ancienne.
7. **Medallion** — Bronze conserve le brut exporté, puis Databricks construit Silver et Gold pour l'analyse historique.

## Questions probables
**Pourquoi Kafka ?** Son journal conserve les messages et permet leur relecture depuis les offsets.

**Pourquoi le mode `append` pour les sessions ?** Dans Spark 3.5.3, `update` n'est pas supporté par l'agrégation
`session_window`. `append` fournit une session complète une seule fois après le watermark, au prix d'une latence
supplémentaire.

**Comment sont calculées les gravités ?** Pour la porte : INFORMATION sous 120 s, AVERTISSEMENT de 120 à 300 s inclus,
CRITIQUE au-delà. Pour la température, la grille précédente est conservée à partir de la durée et de l'écart maximal.

**Que deviennent les événements très tardifs ?** Un événement au-delà du watermark peut être ignoré par l'agrégation à
état; l'export brut Kafka vers Parquet permet encore de l'inspecter côté Bronze.

**Comment vérifie-t-on la reprise ?** Arrêter brutalement `spark-app`, le redémarrer, puis vérifier que les requêtes
redémarrent depuis leurs checkpoints et que les upserts PostgreSQL ne créent pas de doublons.

**Comment tester l'alerte sans les sinks externes ?** Définir `ALERT_SINK=console` pour le prototype; le mode normal
`kafka` conserve les sorties PostgreSQL, Kafka et Parquet.

**Quelles sont les limites ?** Le référentiel est statique pendant l'exécution; le watermark est global à la source;
la finalisation d'une session dépend de la progression du temps événementiel. Les écritures multi-sinks ne sont pas
atomiques.

## Démonstrations à préparer
1. **Données normales** — laisser les mesures régulières s'écouler et vérifier températures, fenêtres et statut normal.
2. **Données tardives** — observer l'effet d'un événement dont l'heure événementielle précède le watermark courant.
3. **Crash puis reprise** — arrêter puis relancer Spark et contrôler les checkpoints, les métriques et l'absence de doublons
   PostgreSQL.

Pour le rendu, expliquer sur une page le compromis du watermark, présenter les trois démonstrations et limiter le rapport
à dix pages. Les entrées de démonstration restent des données de test, elles ne sont pas codées en dur dans le pipeline.
