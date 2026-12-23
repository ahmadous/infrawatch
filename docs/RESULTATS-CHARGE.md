# Essai de charge local — 17 décembre 2026

> Cet essai a été réalisé avant la modification imposant au simulateur de passer par l’API HTTP. Il documente une version antérieure et ne démontre pas la capacité de la version actuelle.

## Méthode

Commande : `RATE=833 SECONDS=60 CONCURRENCY=100 node tests/load.cjs`.

Le script a prévu 49 980 requêtes HTTP, à une cadence cible de 833 par seconde, avec au plus 100 requêtes simultanées. Chaque requête publie un événement CPU ou mémoire ; un client Socket.IO distinct observe les événements diffusés par le consumer. API, générateur, client observateur et Kafka tournaient localement, avec la simulation normale active. Ceci est un seul essai, pas une campagne de performances.

| Mesure | Résultat |
| --- | ---: |
| Événements prévus et tentés | 49 980 |
| Réponses HTTP 201 | 49 980 |
| Erreurs ou délais HTTP | 0 |
| Événements acceptés observés par le client Socket.IO | 49 980 |
| Temps pour démarrer toutes les requêtes | 85,92 s |
| Temps pour terminer les requêtes HTTP | 86,05 s |
| Débit moyen de démarrage observé | 581,7 événements/s |
| Délai API → client Socket.IO, médiane | 193 ms |
| Délai API → client Socket.IO, 95e percentile | 425 ms |
| Délai API → client Socket.IO, maximum | 960 ms |

La cible de 833 événements/s **n'a pas été atteinte sur cet essai** : les 49 980 requêtes ont pris environ 86 secondes, pas 60. Le débit indiqué mesure la vitesse de démarrage des requêtes par le générateur, non une capacité durable garantie. Le générateur partage la machine avec les services ; cet essai ne permet pas d'identifier seul le facteur limitant. Les délais sont mesurés entre la date générée dans l'API et la réception par un client Socket.IO ; ils ne mesurent ni la latence HTTP complète ni le rendu du navigateur. Les horloges des processus doivent être synchronisées.

Les événements observés ne prouvent pas une garantie de livraison durable : le test ne couvre pas les coupures Kafka, la persistance, les redémarrages, plusieurs utilisateurs, les pics prolongés ou une infrastructure distribuée. Le tableau de bord ne conserve que 100 événements récents. Un timeout HTTP peut masquer une publication réussie ; un événement non observé peut résulter de la connexion du client, sans nécessairement indiquer une perte Kafka. Répéter les tests avec un générateur séparé, mesurer CPU/mémoire, latence, débit et retard consumer, puis tester les pannes avant toute conclusion de dimensionnement.
