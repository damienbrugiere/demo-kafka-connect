# 🚀 Kafka avec OAuth2 Keycloak - Configuration complète

Ce projet démontre une configuration complète de Kafka avec l'authentification OAuth2 via Keycloak en mode KRaft.

## 🎯 Démarrage rapide

### 1. Démarrer l'environnement

```bash
docker-compose down -v
docker-compose up -d
```

### 2. Vérifier les logs

```bash
# Vérifier Keycloak
docker logs -f keycloak

# Vérifier Kafka
docker logs -f kafka

# Vérifier Kafka Connect
docker logs -f kafka-connect
```

### 3. Accéder aux interfaces

- **Keycloak**: http://localhost:8080 (admin/admin)
- **Kafka UI**: http://localhost:8081
- **Kafka Connect API**: http://localhost:8083

## 📚 Documentation

- **[Guide ACL et Topics Keycloak](./KEYCLOAK_TOPICS_ACL.md)** - Comment associer des topics Kafka aux realms Keycloak et gérer les permissions

## 🔒 Configuration OAuth2

### Clients Keycloak configurés

| Client ID | Secret | Utilisation |
|-----------|--------|-------------|
| `kafka-broker` | `kafka-broker-secret` | Communication inter-broker Kafka |
| `kconnect-client` | `kconnect-secret` | Kafka Connect |
| `kafka-ui-client` | `kui-secret` | Interface Kafka UI |
| `kafka-client` | `kclient-secret` | Clients CLI et applications |

### Configuration Kafka

Kafka utilise OAUTHBEARER avec les paramètres suivants:
- **Mécanisme SASL**: OAUTHBEARER
- **Token endpoint**: `http://keycloak:8080/realms/kafka/protocol/openid-connect/token`
- **JWKS endpoint**: `http://keycloak:8080/realms/kafka/protocol/openid-connect/certs`
- **Issuer**: `http://keycloak:8080/realms/kafka`

---

# 🚀 Environnement Kafka avec OAuth2 Keycloak

Ce projet Docker Compose déploie un environnement complet prêt à l'emploi pour travailler avec Kafka sécurisé par OAuth2.

## Fonctionnalités

- **Keycloak** pour la gestion des tokens OAuth2
- **Kafka 3.7** (mode KRaft) configuré en SASL/OAUTHBEARER
- **Kafka Connect** pour connecter des sources/destinations (JDBC, etc.)
- **PostgreSQL** et **MySQL** pour des connecteurs de test
- **Kafka UI** pour visualiser les topics et envoyer/recevoir des messages

## Structure du projet

```
.
├── docker-compose.yml
└── keycloak/
    └── kafka-realm.json
```

## Architecture

| Service | Description |
|---------|-------------|
| `keycloak` | Fournit l'authentification OAuth2 et les tokens JWT utilisés par Kafka |
| `kafka` | Cluster Kafka 3.7 sans Zookeeper (mode KRaft), configuré en SASL/OAUTHBEARER |
| `kafka-connect` | Service de connecteurs Kafka (JDBC, etc.) utilisant un token OAuth2 |
| `postgres` | Base de données PostgreSQL de test |
| `mysql` | Base de données MySQL de test |
| `kafka-ui` | Interface web pour explorer les topics et les messages |

## Prérequis

- Docker ≥ 20.x
- Docker Compose ≥ 2.x
- 4 Go de RAM minimum (pour le cluster complet)

## Installation et démarrage

### 1. Démarrer tous les services

```bash
docker-compose up -d
```

Cela lance :
- Keycloak sur le port 8080
- Kafka sur le port 9092
- Kafka Connect sur le port 8083
- Kafka UI sur le port 8081
- PostgreSQL sur le port 5432
- MySQL sur le port 3306

### 2. Configuration de Keycloak

Accédez à l'interface d'administration Keycloak :
- URL : http://localhost:8080
- Utilisateur : `admin`
- Mot de passe : `admin`

> ℹ️ Le realm `kafka` est déjà importé automatiquement via le fichier `keycloak/kafka-realm.json`.

#### Clients configurés :

| Client ID | Secret | Utilisation |
|-----------|--------|-------------|
| `kconnect-client` | kconnect-secret | Utilisé par Kafka Connect |
| `kafka-ui-client` | kui-secret | Utilisé par Kafka UI |
| `kafka-client` | kclient-secret | Pour les clients CLI ou applications externes |

### 3. Accès à Kafka UI

Accédez à l'interface web : http://localhost:8081

Fonctionnalités disponibles :
- Visualisation des topics
- Création de nouveaux topics
- Envoi de messages
- Lecture des messages

> 🔒 L accès à Kafka se fait via OAuth2 avec le client `kafka-ui-client`.

## Test en ligne de commande (optionnel)

Pour tester un producteur/consommateur Kafka en CLI :

### 1. Créer un fichier `client_jaas.conf`

```properties
org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required
  oauth.client.id="kafka-client"
  oauth.client.secret="kclient-secret"
  oauth.token.endpoint.uri="http://localhost:8080/realms/kafka/protocol/openid-connect/token";
```

### 2. Lancer un producteur

export KAFKA_OPTS="-Djava.security.auth.login.config=client_jaas.conf"
kafka-console-producer \
  --broker-list localhost:9092 \
  --topic test-topic \


3️⃣ Dans une autre console, lance un consommateur :

export KAFKA_OPTS="-Djava.security.auth.login.config=client_jaas.conf"
kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic test-topic \
  --from-beginning \
  --consumer.config <(echo -e "security.protocol=SASL_PLAINTEXT\nsasl.mechanism=OAUTHBEARER\nsasl.login.callback.handler.class=org.apache.kafka.common.security.oauthbearer.secured.OAuthBearerLoginCallbackHandler")

🧩 Exemple : Connecteur Kafka Connect JDBC (PostgreSQL)
🧱 Objectif

Lire une table PostgreSQL et publier ses changements dans un topic Kafka (postgres-test).

🧰 Prérequis

La base PostgreSQL (conteneur postgres) contient une base testdb avec utilisateur user/pass.

Connecte-toi pour créer une table simple :

docker exec -it postgres psql -U user -d testdb


Et exécute :

CREATE TABLE people (
  id SERIAL PRIMARY KEY,
  name VARCHAR(255),
  age INT
);

INSERT INTO people (name, age) VALUES
('Alice', 28),
('Bob', 35);

⚙️ Créer le connecteur JDBC Source

Kafka Connect expose une API REST sur http://localhost:8083
.

Envoie la configuration suivante :

curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "postgres-source",
    "config": {
      "connector.class": "io.confluent.connect.jdbc.JdbcSourceConnector",
      "connection.url": "jdbc:postgresql://postgres:5432/testdb",
      "connection.user": "user",
      "connection.password": "pass",
      "mode": "incrementing",
      "incrementing.column.name": "id",
      "topic.prefix": "postgres-",
      "poll.interval.ms": 10000
    }
  }'

✅ Vérification

1️⃣ Ouvre http://localhost:8081

2️⃣ Va dans le topic postgres-people
3️⃣ Tu verras les messages JSON produits par le connecteur à partir de ta table PostgreSQL.

🧩 Personnalisation
🔐 Ajouter un nouveau client Keycloak

Tu peux simplement modifier le fichier keycloak/kafka-realm.json et ajouter une entrée dans la section "clients" :

{
  "clientId": "mon-app-client",
  "secret": "mon-secret",
  "serviceAccountsEnabled": true,
  "protocol": "openid-connect"
}


Ensuite relance :

docker-compose down -v
docker-compose up -d

🧱 Ports utilisés
Service	Port
Keycloak	8080
Kafka	9092
Kafka Connect	8083
Kafka UI	8081
PostgreSQL	5432
MySQL	3306
🧹 Nettoyage
docker-compose down -v

💡 Notes

Ce setup fonctionne sans Zookeeper grâce au mode KRaft introduit dans Kafka 3.x

Keycloak gère toute la sécurité OAuth2, avec un issuer :
http://keycloak:8080/realms/kafka

Kafka UI est un client OAuth2 sécurisé (pas de credentials en clair).