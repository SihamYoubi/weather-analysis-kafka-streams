#  Analyse de Données Météorologiques avec Kafka Streams

Ce projet Java Maven utilise **Apache Kafka Streams** pour traiter en temps réel des données météorologiques.

---

##  Technologies

- Apache Kafka & Kafka Streams
- Maven
- Docker / Docker Compose

---

##  Fonctionnalités

- Lecture de données météorologiques brutes depuis le topic Kafka `weather-input`.
- Transformation des données :
    - Filtrage des températures au-dessus d’un certain seuil.
    - Conversion de la température Celsius → Fahrenheit.
    - Calcul de la moyenne de température par station.
- Écriture des résultats transformés dans le topic Kafka `weather-output`.

---

##  Captures d'écran

###  Entrée des valeurs dans le topic Kafka

<img src="screenshots/image-1.JPG" alt="Valeurs météo entrées dans Kafka">

###  Résultat après traitement Kafka Streams

<img src="screenshots/image-2.JPG" alt="Résultat traité dans Kafka Streams">

