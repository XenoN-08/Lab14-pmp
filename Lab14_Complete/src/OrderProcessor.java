import java.util.*;
import java.util.concurrent.CompletableFuture;

public class OrderProcessor {
    public static void main(String[] args) {
        OrderProcessingService service = new OrderProcessingService();

        List<Order> orders = Arrays.asList(
            new Order("ORD001", "PROD001", 2, "customer1@example.com"),
            new Order("ORD002", "PROD002", 10, "customer2@example.com"),
            new Order("ORD003", "PROD003", 5, "customer3@example.com"),
            new Order("ORD004", "PROD004", 1, "customer4@example.com"),
            new Order("ORD005", "PROD005", 3, "customer5@example.com"),
            new Order("ORD006", "PROD999", 1, "customer6@example.com"), // Несуществующий
            new Order("ORD007", "PROD001", 100, "customer7@example.com") // Слишком много
        );

        try {
            CompletableFuture<List<OrderResult>> resultsFuture = service.processMultipleOrders(orders);
            List<OrderResult> results = resultsFuture.join();
        } finally {
            service.shutdown();
        }
    }
}
