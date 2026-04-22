# 🚀 StreamLine: Real-Time IoT Monitoring Platform

**StreamLine** est une architecture microservices robuste conçue pour l'ingestion, le traitement et la visualisation de données IoT en temps réel. Le système utilise un pipeline asynchrone pour garantir une haute disponibilité et une résilience totale face aux pannes d'infrastructure.

## 🏗️ Architecture du Système
Le projet est décomposé en services autonomes orchestrés via **Docker Compose** :

1.  **Ingestion API** (`.NET 10`) : Point d'entrée REST qui reçoit les données des capteurs et les publie instantanément dans **RabbitMQ**.
2.  **RabbitMQ** : Message Broker assurant le découplage des services et la fiabilité du transport des données.
3.  **Processor** : Service de persistance qui consomme les messages, applique des politiques de résilience (**Polly**), et stocke les données dans **PostgreSQL**.
4.  **Analytics Service** : Worker traitant les flux pour mettre à jour un cache **Redis** et notifier le dashboard via un pattern **Pub/Sub**.
5.  **Live Dashboard** : Interface web temps réel utilisant **SignalR** et **Chart.js** pour une visualisation fluide sans rafraîchissement.

## 🛠️ Stack Technique
* **Backend** : .NET 10 (C#)
* **Bases de données** : PostgreSQL (Persistance), Redis (Cache & Pub/Sub)
* **Messagerie** : RabbitMQ (Asynchrone)
* **Communication Temps Réel** : SignalR
* **Résilience** : Polly (Retry policy avec Exponential Backoff)
* **Frontend** : ASP.NET Razor Pages, Bootstrap 5, Chart.js
* **DevOps & Tests** : Docker Compose, xUnit, Moq

## ✨ Fonctionnalités Clés
* **Visualisation Live** : Mise à jour instantanée des graphiques dès qu'une donnée touche l'API.
* **Tolérance aux pannes** : Grâce à RabbitMQ et Polly, le système ne perd aucune donnée même si la base de données PostgreSQL est temporairement indisponible.
* **Scalabilité** : Architecture prête pour le cloud, chaque composant peut être scalé indépendamment.
* **Qualité de code** : Logique métier validée par des tests unitaires isolés (Mocks).

## 🚀 Démarrage Rapide

### Prérequis
* Docker et Docker Compose installés sur votre machine.

1. Cloner le projet : `git clone https://github.com/Naruki95/streamline.git`
2. Lancer l'infrastructure : `docker-compose up -d --build`
3. Accéder au dashboard : `http://localhost:8081`
4. Envoyer une donnée de test (Postman/Curl) sur `http://localhost:5001/ingest`

## 🧪 Tests
Lancer la suite de tests unitaires :
```bash
dotnet test
