# Préparer la présentation

## Message principal

InfraWatch est une démonstration locale de supervision : des mesures simulées traversent une API, Kafka et un consumer avant d'être présentées en temps réel. Elle montre un parcours fonctionnel et quelques choix de conception ; elle ne prétend pas être une plateforme PGS de production.

## Démonstration (5 minutes)

1. Démarrer Kafka, l'API et le frontend selon le README. Attendre les premières mesures CPU et mémoire.
2. Ouvrir http://localhost:3000/docs et exécuter `POST /events` avec une source et une valeur entre 0 et 100. Montrer le code 201, puis une valeur invalide à 101 et le code 400. Revenir au dashboard pour observer la mesure. Swagger n'est pas une preuve de charge ou de sécurité.
3. Présenter le flux : `POST /events` valide une mesure ; le producteur l'envoie au topic `monitoring.events` ; le consumer met à jour l'état et diffuse aux clients via Socket.IO. Les deux graphiques ECharts représentent les mesures reçues.
4. Cliquer sur **Simuler un incident** : choisir un serveur et une métrique ; la valeur atteint 96 % et l'alerte correspondante s'ouvre. L'acquitter pour indiquer qu'elle a été prise en charge ; elle reste ouverte jusqu'au retour sous 90 %. Expliquer que l'incident de démonstration dure environ 20 secondes.
5. Cliquer sur **Simuler une coupure**. Expliquer que le bouton coupe la connexion Socket.IO côté navigateur pendant huit secondes, puis la rouvre. Pour une panne réelle de transport, Socket.IO essaie aussi automatiquement de se reconnecter. Après connexion, l'API fournit les données récentes encore en mémoire.
6. Conclure sur les limites : historique borné et volatil, pas d'authentification, absence de preuve de capacité à 50 000 événements/minute.

## Réponses utiles pour le questionnaire

### Synchrone et asynchrone

L'appel HTTP attend la validation et la confirmation de publication par Kafka avant de répondre avec le statut 201. Le traitement de l'événement par le consumer et son affichage arrivent ensuite de façon asynchrone. Une réponse 201 ne garantit pas qu'un navigateur a déjà affiché l'événement.

### Pourquoi Kafka et Socket.IO ?

Kafka découple la réception des événements de leur traitement et permet à des groupes de consumers de lire un flux. Socket.IO fournit une connexion temps réel au dashboard et des tentatives de reconnexion. Un événement a un identifiant ; le client l'utilise pour dédupliquer lors du rechargement de l'historique récent. Il faut toutefois concevoir l'idempotence et la reprise sur toute la chaîne pour une version durable.

### 50 000 événements par minute

Cela représente environ **833 événements par seconde en moyenne**, sans compter les pics. Un essai local antérieur à la modification du simulateur a atteint environ 582 démarrages de requêtes par seconde sur 85,92 secondes, et non la cible de 833/s ; voir [RESULTATS-CHARGE.md](RESULTATS-CHARGE.md). Il ne valide pas les performances de la version actuelle. Un script de charge local mesure le débit réel et les événements vus par un client Socket.IO ; il ne démontre pas à lui seul la tenue en production, la résistance aux pannes ou le rendu de tous les événements par le navigateur. Avant de dimensionner, mesurer la taille des messages, les pointes, la latence attendue, la conservation et le nombre de consommateurs, puis exécuter des tests de charge et de panne.

Une architecture possible : collecteurs et API derrière un répartiteur → Kafka partitionné → traitements temps réel et règles d'alertes → stockage adapté aux séries temporelles et aux recherches → API de consultation et passerelles WebSocket → dashboards. Le nombre de partitions doit tenir compte du parallélisme et de l'ordre requis : les événements d'une même source peuvent partager une clé pour conserver leur ordre dans une partition. Prévoir aussi la gestion des doublons, les retries, les messages invalides, le suivi des offsets et du retard des consumers. Les technologies exactes dépendent des contraintes : Flink ou Spark ne sont pas nécessaires pour cette démonstration.

### Tableau de bord à forte fréquence

Ne pas transmettre ni rendre chaque événement brut à chaque utilisateur sans mesure préalable. Envisager l'agrégation ou l'échantillonnage côté serveur, le regroupement des mises à jour côté client, la virtualisation des listes et des fenêtres de données bornées. Mesurer les temps de rendu, la mémoire et la latence ; nettoyer les abonnements et les timers. Ici, l'historique est limité à 100 événements et le graphique à 30 points disponibles par type, mais aucun test ne prouve une capacité de 10 000 mises à jour par minute.

### Sécurité et exploitation

Pour une exposition réelle : TLS, authentification adaptée (par exemple OAuth2/OIDC), autorisation par rôles, limitation de débit, validation des entrées, gestion des secrets, journal d'audit et isolation réseau. Sécuriser aussi Kafka et les connexions WebSocket. Ajouter des diagnostics distincts de disponibilité et de préparation, métriques de latence et de retard Kafka, traces, alertes sur les services, sauvegardes et procédures de reprise. Le endpoint actuel `/health` vérifie seulement que le processus HTTP répond.

### UX en supervision

Afficher l'état de connexion, rendre le seuil et la gravité lisibles sans dépendre uniquement de la couleur et réduire les actions nécessaires. Une alerte acquittée indique une prise en charge, pas une résolution. Pour un directeur, privilégier une synthèse, les tendances et les impacts métier ; pour un opérateur, montrer les sources, le détail, la chronologie et les actions. Ces vues distinctes ne sont pas implémentées ici.

### Reprise après coupure

L'API conserve seulement les 100 derniers événements en mémoire. Après reconnexion, le client les recharge : une coupure longue, un redémarrage ou un volume supérieur peut donc entraîner des données manquantes. Une vraie reprise durable nécessite un stockage et un mécanisme de curseur ou de relecture avec gestion des doublons et des droits d'accès.
