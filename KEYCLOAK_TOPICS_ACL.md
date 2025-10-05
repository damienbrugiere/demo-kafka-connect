# 🔐 Associer des Topics Kafka aux Realms Keycloak

Ce guide explique comment configurer des **ACL (Access Control Lists)** pour contrôler l'accès aux topics Kafka en utilisant OAuth2 et Keycloak.

## 📋 Table des matières

- [Concepts de base](#concepts-de-base)
- [Configuration Keycloak](#configuration-keycloak)
- [Configuration Kafka ACL](#configuration-kafka-acl)
- [Exemples pratiques](#exemples-pratiques)
- [Troubleshooting](#troubleshooting)

---

## Concepts de base

### Architecture OAuth2 + Kafka

```
┌─────────────┐      1. Demande token      ┌──────────────┐
│   Client    │ ───────────────────────────>│   Keycloak   │
│ (Producer/  │ <───────────────────────────│   (Realm)    │
│  Consumer)  │      2. Token JWT          └──────────────┘
└─────────────┘                                     │
       │                                            │ 3. Validation
       │ 4. Connexion + Token                       │    JWKS
       ↓                                            ↓
┌─────────────────────────────────────────────────────────┐
│                    Kafka Broker                         │
│  ┌────────────────────────────────────────────────┐    │
│  │  OAuth Validator                                │    │
│  │  - Vérifie signature JWT                        │    │
│  │  - Extrait les claims (roles, scopes)           │    │
│  │  - Mappe vers permissions Kafka                 │    │
│  └────────────────────────────────────────────────┘    │
│                                                         │
│  ┌────────────┐  ┌────────────┐  ┌────────────┐       │
│  │  Topic A   │  │  Topic B   │  │  Topic C   │       │
│  └────────────┘  └────────────┘  └────────────┘       │
└─────────────────────────────────────────────────────────┘
```

### Éléments clés

- **Realm** : Espace de gestion des utilisateurs/clients dans Keycloak
- **Client** : Application qui se connecte à Kafka (producteur, consommateur, connect)
- **Roles** : Permissions associées aux clients (ex: `kafka-admin`, `topic-reader`)
- **Claims** : Informations dans le token JWT (ex: `roles`, `groups`, `scopes`)

---

## Configuration Keycloak

### 1. Créer des Roles pour les Topics

Dans Keycloak Admin Console (http://localhost:8080):

#### a) Créer des Realm Roles

1. **Realm Settings** → **Roles** → **Add Role**
2. Créer les roles suivants :

```json
// Roles recommandés
{
  "kafka-admin": "Administration complète de Kafka",
  "topic-orders-read": "Lecture du topic 'orders'",
  "topic-orders-write": "Écriture dans le topic 'orders'",
  "topic-users-read": "Lecture du topic 'users'",
  "topic-users-write": "Écriture dans le topic 'users'"
}
```

#### b) Créer un Client avec les Roles

1. **Clients** → **Create client**
   - Client ID: `order-service`
   - Client authentication: ON
   - Service accounts roles: ON

2. **Credentials** → Noter le `Client Secret`

3. **Service Account Roles** → **Assign role**
   - Sélectionner : `topic-orders-read`, `topic-orders-write`

### 2. Configurer les Client Scopes

1. **Client Scopes** → **Create client scope**
   - Name: `kafka-permissions`
   - Protocol: `openid-connect`

2. **Mappers** → **Add mapper** → **User Realm Role**
   - Name: `realm-roles`
   - Mapper Type: `User Realm Role`
   - Token Claim Name: `roles`
   - Claim JSON Type: `String`
   - Add to ID token: ON
   - Add to access token: ON
   - Add to userinfo: ON

3. Associer le scope au client :
   - **Clients** → `order-service` → **Client Scopes**
   - Ajouter `kafka-permissions` comme **Default**

### 3. Exemple de Token JWT généré

```json
{
  "exp": 1759705000,
  "iat": 1759701400,
  "iss": "http://keycloak:8080/realms/kafka",
  "sub": "order-service",
  "azp": "order-service",
  "roles": [
    "topic-orders-read",
    "topic-orders-write"
  ],
  "scope": "email profile"
}
```

---

## Configuration Kafka ACL

### 1. Activer les ACL dans Kafka

Modifier `docker-compose.yml` :

```yaml
kafka:
  environment:
    # Activer l'authorizer
    KAFKA_AUTHORIZER_CLASS_NAME: org.apache.kafka.metadata.authorizer.StandardAuthorizer
    KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND: "false"  # ⚠️ Désactiver pour forcer les ACL
    
    # Configuration OAuth2 avancée
    KAFKA_PRINCIPAL_BUILDER_CLASS: io.strimzi.kafka.oauth.server.OAuthKafkaPrincipalBuilder
```

**⚠️ Important** : `KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND: "false"` force l'utilisation des ACL. Sans ACL définie, l'accès sera **refusé**.

### 2. Mapper les Roles Keycloak vers les Principals Kafka

Configurer le mapping dans le listener OAuth2 :

```yaml
# Dans docker-compose.yml, section kafka
KAFKA_LISTENER_NAME_SASL_PLAINTEXT_OAUTHBEARER_SASL_SERVER_CALLBACK_HANDLER_CLASS: io.strimzi.kafka.oauth.server.JaasServerOauthValidatorCallbackHandler

# Ajouter les paramètres de validation
KAFKA_OAUTH_VALID_ISSUER_URI: http://keycloak:8080/realms/kafka
KAFKA_OAUTH_JWKS_ENDPOINT_URI: http://keycloak:8080/realms/kafka/protocol/openid-connect/certs

# Mapper le claim 'roles' vers le principal
KAFKA_OAUTH_USERNAME_CLAIM: sub  # Utilise 'sub' (client ID) comme username
```

### 3. Créer les ACL Kafka

Se connecter au conteneur Kafka :

```bash
docker exec -it kafka bash
```

#### Accorder le droit de LECTURE sur le topic `orders`

```bash
/opt/kafka/bin/kafka-acls.sh \
  --bootstrap-server kafka:9092 \
  --add \
  --allow-principal User:order-service \
  --operation Read \
  --topic orders \
  --group '*' \
  --command-config /tmp/admin.properties
```

#### Accorder le droit d'ÉCRITURE sur le topic `orders`

```bash
/opt/kafka/bin/kafka-acls.sh \
  --bootstrap-server kafka:9092 \
  --add \
  --allow-principal User:order-service \
  --operation Write \
  --topic orders \
  --command-config /tmp/admin.properties
```

#### Créer `/tmp/admin.properties` (pour se connecter avec OAuth2)

```properties
sasl.mechanism=OAUTHBEARER
security.protocol=SASL_PLAINTEXT
sasl.jaas.config=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required \
  oauth.client.id="kafka-broker" \
  oauth.client.secret="kafka-broker-secret" \
  oauth.token.endpoint.uri="http://keycloak:8080/realms/kafka/protocol/openid-connect/token";
sasl.login.callback.handler.class=io.strimzi.kafka.oauth.client.JaasClientOauthLoginCallbackHandler
```

---

## Exemples pratiques

### Exemple 1 : Producer avec ACL

#### 1. Créer le topic `orders`

```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --create \
  --topic orders \
  --partitions 3 \
  --replication-factor 1 \
  --command-config /tmp/admin.properties
```

#### 2. Configurer le client Keycloak `order-producer`

Dans Keycloak :
- Client ID: `order-producer`
- Client Secret: `producer-secret`
- Roles: `topic-orders-write`

#### 3. Créer l'ACL Kafka

```bash
/opt/kafka/bin/kafka-acls.sh \
  --bootstrap-server kafka:9092 \
  --add \
  --allow-principal User:order-producer \
  --operation Write \
  --topic orders \
  --command-config /tmp/admin.properties
```

#### 4. Tester le producer

Créer `producer-oauth.properties` :

```properties
bootstrap.servers=kafka:9092
key.serializer=org.apache.kafka.common.serialization.StringSerializer
value.serializer=org.apache.kafka.common.serialization.StringSerializer

# OAuth2 config
sasl.mechanism=OAUTHBEARER
security.protocol=SASL_PLAINTEXT
sasl.jaas.config=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required \
  oauth.client.id="order-producer" \
  oauth.client.secret="producer-secret" \
  oauth.token.endpoint.uri="http://keycloak:8080/realms/kafka/protocol/openid-connect/token";
sasl.login.callback.handler.class=io.strimzi.kafka.oauth.client.JaasClientOauthLoginCallbackHandler
```

Envoyer un message :

```bash
echo "Order #12345" | /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:9092 \
  --topic orders \
  --producer.config producer-oauth.properties
```

✅ **Succès** si le client a le role `topic-orders-write`
❌ **Erreur** `TopicAuthorizationException` sinon

---

### Exemple 2 : Consumer avec ACL

#### 1. Configurer le client Keycloak `order-consumer`

- Client ID: `order-consumer`
- Client Secret: `consumer-secret`
- Roles: `topic-orders-read`

#### 2. Créer les ACL (Read + Consumer Group)

```bash
# Droit de lecture sur le topic
/opt/kafka/bin/kafka-acls.sh \
  --bootstrap-server kafka:9092 \
  --add \
  --allow-principal User:order-consumer \
  --operation Read \
  --topic orders \
  --command-config /tmp/admin.properties

# Droit de consumer group
/opt/kafka/bin/kafka-acls.sh \
  --bootstrap-server kafka:9092 \
  --add \
  --allow-principal User:order-consumer \
  --operation Read \
  --group order-consumer-group \
  --command-config /tmp/admin.properties
```

#### 3. Tester le consumer

Créer `consumer-oauth.properties` :

```properties
bootstrap.servers=kafka:9092
group.id=order-consumer-group
key.deserializer=org.apache.kafka.common.serialization.StringDeserializer
value.deserializer=org.apache.kafka.common.serialization.StringDeserializer

# OAuth2 config
sasl.mechanism=OAUTHBEARER
security.protocol=SASL_PLAINTEXT
sasl.jaas.config=org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required \
  oauth.client.id="order-consumer" \
  oauth.client.secret="consumer-secret" \
  oauth.token.endpoint.uri="http://keycloak:8080/realms/kafka/protocol/openid-connect/token";
sasl.login.callback.handler.class=io.strimzi.kafka.oauth.client.JaasClientOauthLoginCallbackHandler
```

Consommer :

```bash
/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic orders \
  --from-beginning \
  --consumer.config consumer-oauth.properties
```

---

### Exemple 3 : Accès multi-topics avec Wildcard

Accorder l'accès à **tous les topics** commençant par `user-` :

```bash
/opt/kafka/bin/kafka-acls.sh \
  --bootstrap-server kafka:9092 \
  --add \
  --allow-principal User:user-service \
  --operation Read \
  --operation Write \
  --topic user- \
  --resource-pattern-type PREFIXED \
  --command-config /tmp/admin.properties
```

Cela autorise l'accès à :
- `user-events`
- `user-profiles`
- `user-analytics`
- Etc.

---

## Configuration avancée : Custom Authorizer

### Utiliser un Authorizer basé sur les Claims

Pour un contrôle fin basé sur les **claims** du token JWT (et non juste le principal), vous pouvez utiliser **Strimzi Kafka OAuth** avec un authorizer personnalisé.

#### 1. Ajouter la configuration dans `docker-compose.yml`

```yaml
kafka:
  environment:
    # Utiliser le KeycloakRBACAuthorizer de Strimzi
    KAFKA_AUTHORIZER_CLASS_NAME: io.strimzi.kafka.oauth.server.authorizer.KeycloakRBACAuthorizer
    
    # Paramètres Keycloak
    KAFKA_STRIMZI_AUTHORIZATION_TOKEN_ENDPOINT_URI: http://keycloak:8080/realms/kafka/protocol/openid-connect/token
    KAFKA_STRIMZI_AUTHORIZATION_CLIENT_ID: kafka-broker
    KAFKA_STRIMZI_AUTHORIZATION_DELEGATETOKAAFKAACL: "true"
    
    # Mapping des permissions
    KAFKA_STRIMZI_AUTHORIZATION_GRANTS_REFRESH_PERIOD_SECONDS: 60
    KAFKA_STRIMZI_AUTHORIZATION_GRANTS_REFRESH_POOL_SIZE: 5
```

#### 2. Définir les permissions dans Keycloak

Dans Keycloak, créer des **Client Policies** :

1. **Clients** → `order-service` → **Authorization** → **Enable**
2. **Resources** → **Create**
   - Name: `Topic:orders`
   - Type: `Topic`
   - URIs: `/topics/orders`

3. **Policies** → **Create role-based policy**
   - Name: `orders-write-policy`
   - Realm Roles: `topic-orders-write`

4. **Permissions** → **Create resource-based permission**
   - Name: `orders-write-permission`
   - Resources: `Topic:orders`
   - Policies: `orders-write-policy`
   - Decision Strategy: `Affirmative`

---

## Lister les ACL existantes

```bash
# Lister toutes les ACL
/opt/kafka/bin/kafka-acls.sh \
  --bootstrap-server kafka:9092 \
  --list \
  --command-config /tmp/admin.properties

# Lister les ACL pour un topic spécifique
/opt/kafka/bin/kafka-acls.sh \
  --bootstrap-server kafka:9092 \
  --list \
  --topic orders \
  --command-config /tmp/admin.properties

# Lister les ACL pour un principal
/opt/kafka/bin/kafka-acls.sh \
  --bootstrap-server kafka:9092 \
  --list \
  --principal User:order-service \
  --command-config /tmp/admin.properties
```

---

## Supprimer des ACL

```bash
/opt/kafka/bin/kafka-acls.sh \
  --bootstrap-server kafka:9092 \
  --remove \
  --allow-principal User:order-service \
  --operation Write \
  --topic orders \
  --command-config /tmp/admin.properties
```

---

## Troubleshooting

### ❌ Erreur : `TopicAuthorizationException`

**Cause** : Le client n'a pas les permissions nécessaires.

**Solution** :
1. Vérifier que le client existe dans Keycloak
2. Vérifier que le client a les bons roles
3. Vérifier que l'ACL Kafka est créée
4. Vérifier le mapping du principal

```bash
# Tester le token JWT
curl -X POST http://localhost:8080/realms/kafka/protocol/openid-connect/token \
  -d "grant_type=client_credentials" \
  -d "client_id=order-service" \
  -d "client_secret=your-secret" | jq
```

### ❌ Erreur : `Authentication failed`

**Cause** : OAuth2 mal configuré.

**Solution** :
- Vérifier `oauth.token.endpoint.uri`
- Vérifier `client_id` et `client_secret`
- Vérifier que Keycloak est accessible

```bash
# Tester la connectivité Keycloak
docker exec -it kafka curl http://keycloak:8080/realms/kafka/.well-known/openid-configuration
```

### ❌ Erreur : `JWKS endpoint not reachable`

**Cause** : Kafka ne peut pas valider le token.

**Solution** :
```yaml
# Vérifier la configuration
KAFKA_OAUTH_JWKS_ENDPOINT_URI: http://keycloak:8080/realms/kafka/protocol/openid-connect/certs
```

---

## Résumé des étapes

1. ✅ **Créer les Roles dans Keycloak** (`topic-X-read`, `topic-X-write`)
2. ✅ **Créer les Clients Keycloak** avec les roles appropriés
3. ✅ **Configurer les ACL Kafka** pour mapper les principals aux topics
4. ✅ **Tester avec un producer/consumer** OAuth2
5. ✅ **Monitorer les accès** via les logs Kafka

---

## Ressources

- [Strimzi Kafka OAuth](https://github.com/strimzi/strimzi-kafka-oauth)
- [Keycloak Documentation](https://www.keycloak.org/docs/latest/authorization_services/)
- [Kafka ACL Guide](https://kafka.apache.org/documentation/#security_authz)
