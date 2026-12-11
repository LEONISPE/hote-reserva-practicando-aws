package org.patient;


import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestHandler;
import com.amazonaws.services.lambda.runtime.events.SQSEvent;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;
import software.amazon.awssdk.services.s3.presigner.model.GetObjectPresignRequest;
import software.amazon.awssdk.services.sns.SnsClient;
import software.amazon.awssdk.services.sns.model.PublishRequest;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

import java.util.Map;


public class BookingReceiptHandler  implements RequestHandler<SQSEvent, Void> {


    private final S3Client s3Client = S3Client.create();
    private final S3Presigner s3Presigner = S3Presigner.create();
    private final SnsClient snsClient = SnsClient.create();
    private final ObjectMapper objectMapper = new ObjectMapper();

    // Leemos los nombres desde Variables de Entorno de la Lambda
    private final String privateBucket = System.getenv("PRIVATE_BUCKET_NAME");
    private final String snsTopicArn = System.getenv("SNS_TOPIC_ARN");


    @Override
    public Void handleRequest(SQSEvent sqsEvent, Context context) {
        for (SQSEvent.SQSMessage msg : sqsEvent.getRecords()) {
            try {
                context.getLogger().log("Procesando mensaje SQS: " + msg.getBody());

                // 1. Parsear el JSON que mandó Spring Boot
                Map<String, Object> data = objectMapper.readValue(
                        msg.getBody(), new TypeReference<>() {});

                String code = String.valueOf(data.get("bookingConfirmationCode"));
                String guestName = String.valueOf(data.get("guestName"));
                String roomType = String.valueOf(data.get("roomType"));
                String checkIn = String.valueOf(data.get("checkInDate"));
                String checkOut = String.valueOf(data.get("checkOutDate"));

                // 2. Construir el comprobante HTML en memoria
                String receiptHtml = """
                        <html>
                        <body style="font-family: Arial, sans-serif; padding: 24px;">
                          <h2>Comprobante de Reserva - Hotel Booking</h2>
                          <p><strong>Código de Confirmación:</strong> %s</p>
                          <p><strong>Huésped:</strong> %s</p>
                          <p><strong>Habitación:</strong> %s</p>
                          <p><strong>Check-in:</strong> %s</p>
                          <p><strong>Check-out:</strong> %s</p>
                        </body>
                        </html>
                        """.formatted(code, guestName, roomType, checkIn, checkOut);

                String fileKey = "receipts/" + code + ".html";

                // 3. Subir el archivo al bucket S3 privado
                s3Client.putObject(
                        PutObjectRequest.builder()
                                .bucket(privateBucket)
                                .key(fileKey)
                                .contentType("text/html; charset=UTF-8")
                                .build(),
                        RequestBody.fromBytes(receiptHtml.getBytes(StandardCharsets.UTF_8))
                );

                // 4. Generar Pre-signed URL temporal (válida por 24 horas)
                GetObjectPresignRequest presignRequest = GetObjectPresignRequest.builder()
                        .signatureDuration(Duration.ofDays(7))
                        .getObjectRequest(GetObjectRequest.builder()
                                .bucket(privateBucket)
                                .key(fileKey)
                                .build())
                        .build();

                String presignedUrl = s3Presigner.presignGetObject(presignRequest).url().toString();

                // 5. Notificar por Amazon SNS
                String emailBody = "Hola " + guestName + ",\n\n"
                        + "Tu reserva (" + code + ") para la habitación " + roomType + " está confirmada.\n"
                        + "Descarga tu comprobante privado aquí (enlace válido por 7 dias):\n"
                        + presignedUrl;

                snsClient.publish(PublishRequest.builder()
                        .topicArn(snsTopicArn)
                        .subject("Confirmación de Reserva: " + code)
                        .message(emailBody)
                        .build());

                context.getLogger().log("Comprobante generado y enviado para: " + code);

            } catch (Exception e) {
                context.getLogger().log("ERROR procesando reserva: " + e.getMessage());
                // Lanzar excepción avisa a SQS que NO borre el mensaje para reintentarlo
                throw new RuntimeException(e);
            }
        }
        return null;
    }
}
