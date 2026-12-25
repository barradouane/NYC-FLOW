# Flow NYC

**Français** · [English](README.en.md)

**538,7 millions de courses · 263 zones · 117 mois**

Flow NYC permet de comparer le nombre moyen de départs de taxis jaunes par jour dans 263 zones de New York. Pour chaque zone, on peut explorer les destinations des passagers, suivre les arrivées selon l’heure et rejouer une journée à partir des données historiques de la NYC TLC.

![Carte des départs moyens par jour, du 1er au 7 septembre 2026](docs/images/historique.png)

*Départs moyens par jour et par zone, calculés sur 710 488 courses du 1er au 7 septembre 2026.*

[Flux entre zones](docs/images/connexions.png) · [Simulation](docs/images/simulation.png)

## Architecture des données

```mermaid
flowchart TD
    A["Fichiers Parquet de la NYC TLC"] --> B["Historique · HDFS et PySpark"]
    A --> C["Simulation · Relecture des courses"]
    B --> D["Indicateurs par zone et par trajet"]
    C --> E["Kafka"]
    E --> F["Spark Structured Streaming"]
    F --> G["Redis · État de la simulation"]
    D --> H["FastAPI"]
    G --> H
    H --> I["Tableau de bord React"]
```

**Historique.** Après [ingestion](services/historical/ingest.py) et nettoyage, [PySpark](services/mobility/main.py) regroupe les courses par origine et destination. Pour chaque mois, le traitement relit les résultats et compare la somme des courses au nombre de lignes valides. Un écart interrompt le calcul avant la [publication des indicateurs](services/mobility/rollups.py).

**Simulation.** Le [service de relecture](services/replay/main.py) publie les courses historiques dans Kafka. [Spark Structured Streaming](services/streaming/main.py) met à jour les événements récents dans Redis et archive le flux dans HDFS.

**Exemple de requête.** Pour retrouver les flux de la semaine affichée sur la carte, le [tableau de bord](dashboard/src/lib/api.ts) peut interroger l’[API](services/api/main.py) sans joindre de jeton utilisateur.

```http
GET /api/mobility/flows?start=2026-09-01&end=2026-09-07
```

## Les données en quelques chiffres

| Repère | Contenu du projet |
| --- | --- |
| Période étudiée | Janvier 2017 à septembre 2026 |
| Mois disponibles | 117 |
| Courses retenues pour l’analyse | 538 690 434 |
| Zones de départ et d’arrivée | 263 |

Chaque course renseigne notamment son début, sa fin, sa distance et ses zones de départ et d’arrivée. Les zones possèdent un numéro et un nom pour faciliter leur repérage sur la carte.

L’année 2026 couvre uniquement les neuf premiers mois. Pour comparer deux années, il faut donc choisir des périodes équivalentes.

## Explorer l’historique

La page **Historique** permet de choisir une période et de répondre à plusieurs questions.

### Où commencent les courses ?

Une carte représente le nombre moyen de départs par jour dans chaque zone. Elle permet de repérer les secteurs les plus actifs et de sélectionner une zone pour l’explorer.

### Quelles zones sont les plus ou les moins fréquentées ?

Un classement présente les zones selon leur activité quotidienne médiane. Cette valeur correspond au milieu des journées une fois celles-ci classées de la moins active à la plus active. Elle décrit une journée typique, en limitant l’influence des journées exceptionnelles.

Le classement peut être trié dans les deux sens pour consulter les zones les plus actives ou celles qui enregistrent le moins de départs.

![Classement des zones selon leur nombre médian de départs par jour](docs/images/classement-zones.png)

*Sur cette même semaine, JFK Airport présente la médiane quotidienne de départs la plus élevée.*

### Quelles zones sont reliées par les courses ?

Un tableau de connexions montre les déplacements entre les lieux de départ et d’arrivée. Il permet de consulter le nombre de courses d’une zone vers une autre ou la part que représente cette destination parmi les départs de l’origine choisie.

![Connexions entre les secteurs de départ et d’arrivée](docs/images/connexions.png)

### À quels moments une zone reçoit-elle le plus de courses ?

Le graphique d’affluence présente les arrivées habituelles selon l’heure. Il permet aussi de choisir une date et une heure pour observer un créneau précis et le comparer à son niveau habituel.

![Affluence de Midtown Center à un instant historique choisi](docs/images/affluence.png)

*Capture en mode « Instant historique » : Midtown Center, le 1er septembre 2026 à 8 h 59, heure de New York.*

## Suivre une journée en simulation

La page **Temps réel simulé** rejoue les courses d’une période historique choisie. Elles apparaissent progressivement, dans l’ordre de leur fin. L’utilisateur peut accélérer le déroulement, mettre la simulation en pause, la reprendre ou l’arrêter.

Le « temps réel » désigne ici le déroulement de cette simulation. Les observations concernent la période historique sélectionnée.

![Commandes pour choisir une période, régler la vitesse et suivre la simulation](docs/images/simulation.png)

### Affluence par zone

Pour une zone d’arrivée, le graphique rapproche deux informations :

- **Les arrivées observées** : les courses terminées déjà prises en compte dans la simulation.
- **Les arrivées habituelles** : la moyenne observée sur les mêmes jours de semaine précédents, avec suffisamment de journées disponibles.

Les deux valeurs portent sur la même durée. Si vingt minutes seulement sont disponibles dans l’heure en cours, la comparaison utilise les mêmes vingt minutes dans les journées de référence.

L’affluence compte des arrivées de courses de taxis jaunes. Elle ne représente pas le nombre de personnes présentes dans le quartier.

### Les jours à venir

Cette vue estime le nombre de départs pour les sept jours qui suivent la date simulée. Elle s’appuie sur l’activité des journées passées comparables et sur les effets déjà observés de certains jours fériés américains.

Elle aide à repérer les journées qui pourraient être les plus actives. Lorsque les données antérieures sont insuffisantes, l’application le signale.

## Comment découvrir l’application ?

1. Choisir une période dans la page **Historique**.
2. Explorer la carte et trier les zones selon leur activité.
3. Consulter les connexions entre les zones de départ et d’arrivée.
4. Ouvrir **Temps réel simulé**, choisir une période et démarrer la simulation.
5. Observer l’affluence d’une zone et consulter les estimations des jours suivants.

Les dates et heures affichées correspondent à New York.

## Quelques résultats observés

Les données du **1er au 7 septembre 2026** comptent **710 488 courses retenues**.

Sur cette semaine :

- La zone **JFK Airport** enregistre **35 223 départs**.
- La zone **Midtown Center** enregistre **28 161 départs**, soit **4 023 départs par jour en moyenne**.

Ces résultats illustrent les comparaisons possibles entre les zones. Leur classement dépend de la période choisie.

## Méthode de lecture

Les observations concernent les **taxis jaunes**. Elles donnent un aperçu de leur activité, avec une couverture qui varie selon les zones et les périodes.

Un nombre élevé de courses indique une forte activité de taxis. Pour établir la présence d’un embouteillage, il faudrait aussi disposer d’informations sur la circulation routière.

Les zones de départ et d’arrivée décrivent les extrémités du déplacement. Elles ne permettent pas de connaître les rues effectivement empruntées.

Les estimations des jours suivants reposent sur les habitudes historiques. Les événements exceptionnels peuvent modifier l’activité réelle.

## Source des données

Les courses proviennent des données publiques de la **New York City Taxi and Limousine Commission**, l’organisme qui encadre les taxis et les véhicules avec chauffeur à New York.

[Consulter la source des données NYC TLC](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
