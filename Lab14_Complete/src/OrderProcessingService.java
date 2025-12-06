import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;

public class OrderProcessingService {
    private ExecutorService executor;
    private Map<String, Product> inventory;
    private Random random;

    public OrderProcessingService() {
        this.executor = Executors.newFixedThreadPool(10);
        this.inventory = initializeInventory();
        this.random = new Random();
    }

    private Map<String, Product> initializeInventory() {
        Map<String, Product> inv = new ConcurrentHashMap<>();
        inv.put("PROD001", new Product("PROD001", "Ноутбук", 150000.0, 10));
        inv.put("PROD002", new Product("PROD002", "Мышь", 3500.0, 50));
        inv.put("PROD003", new Product("PROD003", "Клавиатура", 8500.0, 30));
        inv.put("PROD004", new Product("PROD004", "Монитор", 85000.0, 15));
        inv.put("PROD005", new Product("PROD005", "Наушники", 12000.0, 25));
        return inv;
    }

    public CompletableFuture<Product> checkProductAvailability(Order order) {
        return CompletableFuture.supplyAsync(() -> {
            sleep(1000);
            Product p = inventory.get(order.getProductId());
            if (p == null) throw new RuntimeException("Товар не найден");
            if (p.getStockQuantity() < order.getQuantity())
                throw new RuntimeException("Недостаточно товара");
            System.out.println(order.getOrderId() + ": товар найден — " + p);
            return p;
        }, executor);
    }

    public CompletableFuture<Double> calculatePrice(Order order, Product product) {
        return CompletableFuture.supplyAsync(() -> {
            sleep(500);
            double base = product.getPrice() * order.getQuantity();
            if (order.getQuantity() > 5) {
                base *= 0.9;
                System.out.println(order.getOrderId() + ": применена скидка 10%");
            }
            double total = base * 1.12; // налог 12%
            System.out.println(order.getOrderId() + ": итоговая цена = " + total);
            return total;
        }, executor);
    }

    public CompletableFuture<Boolean> processPayment(Order order, double amount) {
        return CompletableFuture.supplyAsync(() -> {
            sleep(1500);
            if (random.nextInt(100) < 10) {
                throw new RuntimeException("Ошибка платежа");
            }
            System.out.println(order.getOrderId() + ": платеж успешен");
            return true;
        }, executor);
    }

    public CompletableFuture<Void> reserveProduct(Order order, Product product) {
        return CompletableFuture.runAsync(() -> {
            sleep(800);
            synchronized (product) {
                if (product.getStockQuantity() < order.getQuantity())
                    throw new RuntimeException("Недостаточно товара при резервировании");

                product.decreaseStock(order.getQuantity());
            }
            System.out.println(order.getOrderId() + ": товар зарезервирован");
        }, executor);
    }

    public CompletableFuture<Void> sendNotification(Order order, boolean success, double amount) {
        return CompletableFuture.runAsync(() -> {
            sleep(500);
            if (success) {
                System.out.println(order.getOrderId() + ": письмо отправлено, сумма = " + amount);
            } else {
                System.out.println(order.getOrderId() + ": письмо отправлено — заказ отменён");
            }
        }, executor);
    }

    public CompletableFuture<OrderResult> processOrder(Order order) {
        System.out.println("Начало обработки заказа " + order.getOrderId());
        long start = System.currentTimeMillis();

        return checkProductAvailability(order)
                .thenCompose(product ->
                        calculatePrice(order, product)
                                .thenCompose(price ->
                                        processPayment(order, price)
                                                .thenCompose(success -> {
                                                    if (success) return reserveProduct(order, product).thenApply(v -> price);
                                                    else throw new RuntimeException("Платеж не прошёл");
                                                })
                                )
                )
                .thenCompose(finalPrice ->
                        sendNotification(order, true, finalPrice)
                                .thenApply(v -> new OrderResult(order.getOrderId(), true, "OK", finalPrice))
                )
                .exceptionally(ex -> {
                    String msg = ex.getMessage();
                    return new OrderResult(order.getOrderId(), false, msg, 0.0);
                })
                .whenComplete((r, ex) -> {
                    System.out.println("Завершение заказа " + order.getOrderId());
                });
    }

    public CompletableFuture<List<OrderResult>> processMultipleOrders(List<Order> orders) {
        List<CompletableFuture<OrderResult>> futures =
                orders.stream().map(this::processOrder).toList();

        return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                .thenApply(v -> futures.stream().map(CompletableFuture::join).toList());
    }

    private void sleep(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException ignored) {}
    }

    public void shutdown() {
        executor.shutdownNow();
    }
}
