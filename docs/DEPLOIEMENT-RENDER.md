# Déploiement de démonstration : Render et Aiven

Cette configuration propose un service web Render gratuit et un broker Kafka Aiven gratuit. Elle est destinée à une démonstration, pas à la production : endpoints non authentifiés et absence de limitation de débit, mémoire volatile, mise en veille possible et limites de service. Le résultat local du test de charge ne s'applique pas à cette infrastructure.

## Kafka Aiven

Dans la console Aiven, créer un service **Apache Kafka Free**, attendre l'état de disponibilité puis créer le topic `monitoring.events` avec les paramètres imposés par l'offre gratuite. Dans les informations de connexion, utiliser l'hôte et le port Kafka ainsi que les certificats TLS CA, certificat client et clé privée du compte de service. Ne jamais publier ou envoyer la clé privée dans GitHub ou une conversation.

## Blueprint Render

Créer dans Render un Blueprint basé sur ce dépôt et `render.yaml`, puis renseigner dans l'interface privée Render :

- `KAFKA_BROKER` : hôte et port du broker au format `host:port`, sans `https://` ni identifiant.
- `KAFKA_CA` : contenu complet du certificat CA au format PEM.
- `KAFKA_CERT` : contenu complet du certificat client au format PEM.
- `KAFKA_KEY` : contenu complet de la clé privée client au format PEM.

Les valeurs PEM peuvent être saisies sur plusieurs lignes ou avec des retours `\n`. Ne jamais les enregistrer dans le dépôt. Les variables `KAFKA_TLS=true` et `KAFKA_CREATE_TOPIC=false` activent TLS et supposent que le topic existe déjà. Le service web sert React, Swagger et l'API sur la même origine ; Render fournit `PORT`.

Contrôler les logs, puis tester l'URL Render, `/docs`, les mesures, un incident, son acquittement et la reconnexion. Sur l'offre gratuite, Render peut mettre le service en veille et le réveil peut prendre du temps. Aiven peut aussi arrêter un service gratuit inactif. Aucun déploiement distant ou connexion TLS avec Aiven n'a encore été vérifié.
