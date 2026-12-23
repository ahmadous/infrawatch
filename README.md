# InfraWatch

Mini-application de supervision temps réel réalisée pour le test technique. Elle simule l'utilisation CPU et mémoire de trois serveurs, transmet les mesures avec Kafka et les affiche dans un tableau de bord React.

## Prérequis

- Node.js 20 ou plus et npm ;
- Docker Desktop démarré et Docker Compose ;
- ports locaux 3000, 5173 et 9092 disponibles.

## Démarrage

Depuis ce dossier, dans un premier terminal :

```bash
docker compose up -d --wait
cd backend
npm ci
npm run start:dev
```

Dans un second terminal :

```bash
cd frontend
npm ci
npm run dev
```

Ouvrir **http://127.0.0.1:5173/** dans un navigateur. La première mesure apparaît après quelques secondes. L'API doit démarrer après Kafka : le service attend une connexion Kafka lors de son initialisation.

Pour arrêter, utiliser `Ctrl+C` dans chacun des deux terminaux, puis exécuter `docker compose down` depuis la racine. Les données et alertes en mémoire dans l'API sont perdues à son redémarrage ; le conteneur Kafka de démonstration n'utilise pas de volume persistant.

## Démonstration

1. Vérifier le statut **Connecté**, les mesures qui arrivent toutes les trois secondes, le flux et les deux graphiques CPU et mémoire.
2. Choisir un serveur et CPU ou mémoire, puis cliquer sur **Simuler un incident** : une mesure à 96 % est envoyée à Kafka. L'incident est maintenu environ 20 secondes pour permettre de voir et d'acquitter l'alerte. Ensuite la simulation normale reprend et l'alerte est résolue automatiquement.
3. Cliquer sur **Simuler une coupure** : le client ferme volontairement sa connexion Socket.IO pendant huit secondes, puis la rouvre automatiquement. Le bandeau et le statut changent. À la reconnexion, le client recharge le snapshot récent avant de poursuivre la réception.
4. En cas d'interruption réelle de Socket.IO, la bibliothèque tente également de se reconnecter automatiquement. Une coupure réseau réelle peut être testée avec les outils réseau du navigateur ; la commande du dashboard simule uniquement la rupture de sa connexion temps réel, elle ne coupe pas le réseau de l'ordinateur.

## Architecture et décisions

```text
Simulateur -> POST /events (NestJS) -> topic Kafka monitoring.events
                                            |
                                 consumer NestJS
                                            |
                          alertes + historique en mémoire
                                            |
                                Socket.IO -> React / ECharts
```

- Le simulateur intégré envoie une mesure CPU et une mesure mémoire pour chacun des trois serveurs à `POST /events` toutes les trois secondes. Le bouton d'incident envoie lui aussi sa mesure à cette route. Les données sont donc soumises à la même validation HTTP avant publication dans Kafka. La requête interne utilise l'interface locale et le port `PORT` (3000 par défaut) ; `SIMULATOR_API_URL` permet de cibler une autre URL pour les tests. En cas d'échec, aucun contournement direct vers Kafka n'est utilisé ; le prochain cycle périodique réessaie.
- `POST /events` valide `source`, `value` entre 0 et 100 et le type facultatif (`CPU_USAGE` par défaut ou `MEMORY_USAGE`) ; l'API ajoute un identifiant, une unité et une date UTC avant publication. La réponse 201 confirme la publication, pas encore l'affichage.
- Le consumer lit les événements, conserve les 100 dernières mesures et les diffuse aux navigateurs. Chaque graphique affiche les 30 dernières mesures disponibles pour son type. `GET /snapshot` fournit l'état récent, notamment après reconnexion ; le client déduplique les événements par identifiant.
- À partir de 90 %, une alerte critique est ouverte par couple source et métrique. Elle peut être acquittée, mais reste ouverte jusqu'à une mesure inférieure à 90 %, qui la résout. Les alertes sont limitées à 100 en mémoire.
- La connexion Kafka utilise une instance locale en mode KRaft, sans ZooKeeper. La configuration Compose est destinée à une démonstration locale, pas à la production.

## API et Swagger

La documentation interactive est accessible sur **http://localhost:3000/docs** lorsque l'API est démarrée. Pour tester : ouvrir `POST /events`, cliquer sur **Try it out**, entrer l'exemple ci-dessous, puis cliquer sur **Execute**. La réponse 201 confirme la publication dans Kafka ; le dashboard affiche ensuite la mesure après traitement. Une valeur supérieure à 100 renvoie 400. La spécification OpenAPI brute est disponible sur `/docs-json`. Les routes déclenchant un incident ou acquittant une alerte modifient l'état de la démonstration.


| Méthode | Route | Rôle |
| --- | --- | --- |
| GET | `/health` | Vérifier que le processus répond (ne vérifie pas l'état courant de Kafka). |
| GET | `/snapshot` | Obtenir les événements et alertes récents en mémoire. |
| POST | `/events` | Valider et publier une mesure CPU ou mémoire. |
| POST | `/simulate/incident` | Provoquer un incident CPU ou mémoire à 96 % sur un serveur choisi. |
| PATCH | `/alerts/:id/acknowledge` | Acquitter une alerte active. |

Exemple :

```bash
curl -X POST http://localhost:3000/events \
  -H 'Content-Type: application/json' \
  -d '{"source":"server-01","value":95}'
```

Une valeur hors de l'intervalle 0–100 renvoie une erreur HTTP 400. Les événements sont également validés à la consommation avant leur traitement.

## Vérification

```bash
cd backend && npm run build
cd ../frontend && npm run build
```

Avec les trois services démarrés, lancer le test d'intégration depuis la racine : `node tests/integration.cjs`. Il vérifie la validation, le passage par Kafka, les états d'alerte et la reconnexion Socket.IO après une rupture du transport. Pour vérifier spécifiquement le trajet des mesures simulées (API → Kafka → Socket.IO), lancer `node tests/simulator-path.cjs` après compilation du backend, avec Kafka local démarré sur le port 9092.

### Refaire le test de charge

Depuis la racine du projet, lorsque les trois services sont démarrés avec `compose.deploy.yaml`, installer les dépendances du frontend si nécessaire :

```bash
npm ci --prefix frontend
```

Commencer par un essai de 1 000 événements :

```bash
API_URL=http://127.0.0.1:8080 RATE=100 SECONDS=10 CONCURRENCY=100 node tests/load.cjs
```

Pour viser 49 980 événements à 833 par seconde pendant une minute :

```bash
API_URL=http://127.0.0.1:8080 RATE=833 SECONDS=60 CONCURRENCY=100 node tests/load.cjs
```

Si le backend est lancé directement sur le port 3000, retirer `API_URL` ou le remplacer par `http://localhost:3000`. Le script accepte jusqu'à 60 secondes de durée cible ; si la machine ne tient pas la cadence, l'envoi prend plus longtemps. Comparer `attempted` (requêtes tentées), `accepted` (réponses 201), `failedOrTimedOut`, `observedAccepted` (événements reçus par le client Socket.IO), `timeToStartAllSeconds` et `achievedStartsPerSecond`. La latence mesurée va de l'horodatage API à la réception Socket.IO ; elle n'inclut pas le rendu visuel.

Ce test charge fortement l'API, Kafka et le dashboard : utiliser uniquement une instance locale dédiée. Un événement non observé par le client Socket.IO ne prouve pas à lui seul une perte dans Kafka ; un délai HTTP ne prouve pas que la publication a échoué. Les horloges doivent être synchronisées pour interpréter les latences.

Les résultats du premier essai sont dans [docs/RESULTATS-CHARGE.md](docs/RESULTATS-CHARGE.md) : cet essai précède le changement du simulateur et ne valide pas les performances de la version actuelle. Les notes de démonstration et les pistes d'architecture pour le cas PGS sont dans [docs/PRESENTATION.md](docs/PRESENTATION.md).

Pour inspecter l'état de Kafka : `docker compose ps` depuis la racine. Si l'API ne démarre pas, vérifier que Kafka est `healthy` et que le port 9092 est libre. Si le dashboard ne se connecte pas, vérifier que l'API écoute sur le port 3000. Le broker est paramétrable par `KAFKA_BROKER` pour l'API ; la configuration Compose annoncée ici suppose une API exécutée sur l'ordinateur hôte.

## Limites et évolutions

Cette version privilégie une démonstration locale compréhensible : pas d'authentification, de base de données, de haute disponibilité ni de supervision des services. L'historique et les alertes sont volatils. Après reconnexion, seules les 100 mesures encore présentes en mémoire sont récupérables : il ne s'agit pas d'une garantie de livraison complète. Chaque démarrage crée un groupe Kafka de démonstration et ne rejoue pas l'historique précédent ; les offsets ne constituent pas une stratégie de reprise durable. L'acquittement n'est pas attribué à un utilisateur. Pour une mise en production, prévoir persistance, authentification et rôles, contrôle d'accès, rétention, stratégie de reprise/idempotence, observabilité, tests de charge et sécurisation des connexions. Les couleurs et les états ne remplacent pas une validation UX et accessibilité approfondie.

## Exécution des trois services avec Docker

Depuis la racine du projet, pour démarrer les trois services en local :

```bash
docker compose -p infrawatch-full -f compose.deploy.yaml up -d --build --wait
```

Le dashboard est disponible sur `http://127.0.0.1:8080/` et Swagger sur `http://127.0.0.1:8080/docs`. Nginx transmet les requêtes API et Socket.IO au backend ; Kafka n'est pas exposé sur la machine hôte. Arrêt : `docker compose -p infrawatch-full -f compose.deploy.yaml down`.

Cette configuration est liée à `127.0.0.1` et sert à un essai local. Elle ne constitue pas un déploiement public Render : une plateforme adaptée, HTTPS et une configuration de sécurité sont nécessaires avant toute exposition. Les données de l'application restent volatiles.

Pour la configuration envisagée sur Render et Aiven, consulter [docs/DEPLOIEMENT-RENDER.md](docs/DEPLOIEMENT-RENDER.md). Elle ne confirme pas qu’un déploiement distant a réussi.
