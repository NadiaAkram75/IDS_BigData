import java.util.Properties
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord}
import scala.io.Source
import scala.util.Random
import java.time.Instant

// Define the Kafka configuration
val props = new Properties()
props.put("bootstrap.servers", sys.env.getOrElse("KAFKA_BROKER", "kafka:29092"))
props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer")
props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer")

val producer = new KafkaProducer[String, String](props)
val topic = "network_traffic"
val dataFilePath = "/app/data/NSL-KDD/KDDTrain+.txt" // Assuming the file is copied here

// Function to convert a CSV line to a JSON string
def csvToJson(line: String): String = {
    val fields = line.split(",")
    if (fields.length < 42) return "" // Skip incomplete lines

    // NSL-KDD has 41 features + 1 label. We'll use the first 41 as features.
    val features = fields.slice(0, 41).map(s => s.trim.replaceAll("\"", ""))
    val label = fields(41).trim.replaceAll("\"", "")

    // A simplified JSON structure for the Kafka message
    val json = s"""{
        "timestamp": "${Instant.now().toString}",
        "duration": ${features(0)},
        "protocol_type": "${features(1)}",
        "service": "${features(2)}",
        "flag": "${features(3)}",
        "src_bytes": ${features(4)},
        "dst_bytes": ${features(5)},
        "land": ${features(6)},
        "wrong_fragment": ${features(7)},
        "urgent": ${features(8)},
        "hot": ${features(9)},
        "num_failed_logins": ${features(10)},
        "logged_in": ${features(11)},
        "num_compromised": ${features(12)},
        "root_shell": ${features(13)},
        "su_attempted": ${features(14)},
        "num_root": ${features(15)},
        "num_file_creations": ${features(16)},
        "num_shells": ${features(17)},
        "num_access_files": ${features(18)},
        "num_outbound_cmds": ${features(19)},
        "is_host_login": ${features(20)},
        "is_guest_login": ${features(21)},
        "count": ${features(22)},
        "srv_count": ${features(23)},
        "serror_rate": ${features(24)},
        "srv_serror_rate": ${features(25)},
        "rerror_rate": ${features(26)},
        "srv_rerror_rate": ${features(27)},
        "same_srv_rate": ${features(28)},
        "diff_srv_rate": ${features(29)},
        "srv_diff_host_rate": ${features(30)},
        "dst_host_count": ${features(31)},
        "dst_host_srv_count": ${features(32)},
        "dst_host_same_srv_rate": ${features(33)},
        "dst_host_diff_srv_rate": ${features(34)},
        "dst_host_same_src_port_rate": ${features(35)},
        "dst_host_srv_diff_host_rate": ${features(36)},
        "dst_host_serror_rate": ${features(37)},
        "dst_host_srv_serror_rate": ${features(38)},
        "dst_host_rerror_rate": ${features(39)},
        "dst_host_srv_rerror_rate": ${features(40)},
        "attack_type": "${label}"
    }"""
    // Remove newlines and extra spaces for a compact JSON
    json.replaceAll("\\s+", " ").trim
}

println(s"Starting Kafka Producer. Target topic: $topic, Broker: ${props.get("bootstrap.servers")}")

try {
    // Read the data file, skip the header if it exists (NSL-KDD typically has no header)
    val lines = Source.fromFile(dataFilePath).getLines().toList
    val totalLines = lines.length
    var count = 0

    println(s"Found $totalLines records in the dataset. Starting stream simulation...")

    // Stream the data indefinitely (or until stopped)
    while (true) {
        // Pick a random line to simulate real-time, non-sequential traffic
        val line = lines(Random.nextInt(totalLines))
        val jsonMessage = csvToJson(line)

        if (jsonMessage.nonEmpty) {
            val record = new ProducerRecord[String, String](topic, jsonMessage)
            producer.send(record)
            count += 1
            if (count % 100 == 0) {
                println(s"Sent $count records. Last message: ${jsonMessage.take(80)}...")
            }
        }

        // Simulate a realistic traffic rate (e.g., 100ms delay between messages)
        Thread.sleep(100)
    }
} catch {
    case e: Exception =>
        println(s"An error occurred: ${e.getMessage}")
        e.printStackTrace()
} finally {
    producer.close()
    println("Kafka Producer shut down.")
}
