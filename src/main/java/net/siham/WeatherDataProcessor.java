package net.siham;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;

import java.util.Properties;

public class WeatherDataProcessor {
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "weather-processor");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        StreamsBuilder builder = new StreamsBuilder();

        // 1. Lire les messages depuis weather-data
        KStream<String, String> input = builder.stream("weather-data");

        // 2. Traitement : filtrer et transformer
        KStream<String, String> filtered = input
                .mapValues(value -> {
                    String[] parts = value.split(",");
                    String station = parts[0];
                    double tempC = Double.parseDouble(parts[1]);
                    double humidity = Double.parseDouble(parts[2]);

                    if (tempC <= 30.0) return null;

                    double tempF = (tempC * 9 / 5) + 32;

                    return station + "," + tempF + "," + humidity;
                })
                .filter((key, value) -> value != null); // enlever les nulls

        // 3. Grouper par station
        KGroupedStream<String, String> grouped = filtered
                .map((key, value) -> {
                    String[] parts = value.split(",");
                    return KeyValue.pair(parts[0], value);
                })
                .groupByKey();

        // 4. Aggrégation
        KTable<String, String> aggregated = grouped.aggregate(
                () -> "0.0,0.0,0", // initial: sumTempF, sumHumidity, count
                (station, value, aggregate) -> {
                    String[] valParts = value.split(",");
                    double tempF = Double.parseDouble(valParts[1]);
                    double humidity = Double.parseDouble(valParts[2]);

                    String[] aggParts = aggregate.split(",");
                    double sumTempF = Double.parseDouble(aggParts[0]);
                    double sumHumidity = Double.parseDouble(aggParts[1]);
                    long count = Long.parseLong(aggParts[2]);

                    sumTempF += tempF;
                    sumHumidity += humidity;
                    count++;

                    return sumTempF + "," + sumHumidity + "," + count;
                }
        );

        // 5. Formatter le résultat
        KStream<String, String> output = aggregated.toStream().map((station, value) -> {
            String[] parts = value.split(",");
            double sumTemp = Double.parseDouble(parts[0]);
            double sumHumidity = Double.parseDouble(parts[1]);
            long count = Long.parseLong(parts[2]);

            double avgTemp = sumTemp / count;
            double avgHumidity = sumHumidity / count;

            String result = String.format("%s : Température Moyenne = %.2f°F, Humidité Moyenne = %.2f%%", station, avgTemp, avgHumidity);
            return KeyValue.pair(station, result);
        });


        // 6. Écrire dans station-averages
        output.to("station-averages", Produced.with(Serdes.String(), Serdes.String()));

        // 7. Lancer le stream
        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        streams.start();
    }
}
