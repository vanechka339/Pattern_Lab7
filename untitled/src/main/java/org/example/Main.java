package org.example;

import io.reactivex.rxjava3.core.*;
import io.reactivex.rxjava3.schedulers.Schedulers;
import io.reactivex.rxjava3.disposables.Disposable;
import io.reactivex.rxjava3.observables.ConnectableObservable;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class Main {

    public static void main(String[] args) throws InterruptedException {

        // ==================== 1.1 ====================
        System.out.println("--- 1.1 Рефакторинг ---");
        List<Order> orders = Arrays.asList(
                new Order("0-001", Status.DELIVERED, 1500.00),
                new Order("0-002", Status.PENDING, 300.00),
                new Order("0-003", Status.CANCELLED, 75.00),
                new Order("0-004", Status.DELIVERED, 2200.00),
                new Order("0-005", Status.PENDING, 450.00),
                new Order("0-006", Status.DELIVERED, 980.00)
        );

        double total = orders.stream().filter(o -> o.status() == Status.DELIVERED).mapToDouble(Order::amount).sum();
        long count = orders.stream().filter(o -> o.status() == Status.DELIVERED).count();
        System.out.println("Загальна сума: " + total + ", Кількість: " + count);

        // ==================== 1.2 ====================
        System.out.println("\n--- 1.2 Порівняння підходів ---");
        List<String> cities = Arrays.asList("Київ", "Харків", "Одеса", "Дніпро", "Кривий Ріг", "Кропивницький", "Каховка");
        System.out.print("Реактивний: ");
        Observable.fromIterable(cities).filter(c -> c.startsWith("К")).map(String::toUpperCase).sorted().subscribe(c -> System.out.print(c + " "));

        // ==================== 2.1 ====================
        System.out.println("\n\n--- 2.1 Банкомат ---");
        Observable.just("Вставте картку", "Введіть PIN-код", "Оберіть суму: 500 грн", "Видача готівки...", "Дякуємо! Заберіть картку")
                .doOnSubscribe(d -> System.out.println("[БАНКОМАТ] Сесію розпочато"))
                .subscribe(item -> System.out.println(">> " + item),
                        err -> System.out.println("[БАНКОМАТ] Помилка: " + err),
                        () -> System.out.println("[БАНКОМАТ] Сесію завершено"));

        // ==================== 3.2 flatMap vs concatMap ====================
        System.out.println("\n--- 3.2 flatMap() та concatMap() ---");
        List<FoodOrder> foodOrders = Arrays.asList(
                new FoodOrder("ZAM-01", Arrays.asList("Піца", "Кола")),
                new FoodOrder("ZAM-02", Arrays.asList("Перша страва", "Фанта"))
        );

        System.out.println("flatMap (паралельно):");
        Observable.fromIterable(foodOrders)
                .flatMap(order -> Observable.fromIterable(order.items()).delay(300, TimeUnit.MILLISECONDS))
                .subscribe(item -> System.out.println("  >> " + item));
        Thread.sleep(1000);

        // ==================== 4.2 Maybe та Completable ====================
        System.out.println("\n--- 4.2 Реєстрація ---");
        validateInput()
                .andThen(saveToDatabase())
                .andThen(generateToken())
                .subscribe(
                        token -> System.out.println("[УСПІХ] Токен: " + token),
                        err -> System.out.println("[ПОМИЛКА] " + err.getMessage())
                );
        Thread.sleep(2000);

        // ==================== 6.2 Flowable DROP ====================
        System.out.println("\n--- 6.2 Backpressure DROP ---");
        AtomicInteger dropped = new AtomicInteger(0);
        Flowable.range(1, 100)
                .onBackpressureDrop(item -> dropped.incrementAndGet())
                .observeOn(Schedulers.computation(), false, 1)
                .subscribe(new Subscriber<Integer>() {
                    private Subscription s;
                    @Override public void onSubscribe(Subscription s) { this.s = s; s.request(1); }
                    @Override public void onNext(Integer i) {
                        try { Thread.sleep(50); } catch (Exception e) {}
                        System.out.print(i + " ");
                        s.request(1);
                    }
                    @Override public void onError(Throwable t) {}
                    @Override public void onComplete() { System.out.println("\nВідкинуто: " + dropped.get()); }
                });

        Thread.sleep(3000);
        System.out.println("\n=== РОБОТУ ЗАВЕРШЕНО ===");
    }

    // --- ДОПОМІЖНІ КЛАСИ ТА МЕТОДИ ---

    enum Status { DELIVERED, PENDING, CANCELLED }
    record Order(String id, Status status, double amount) {}
    record FoodOrder(String orderId, List<String> items) {}
    record Product(String name, double priceUsd) {}

    static Completable validateInput() {
        return Completable.fromAction(() -> {
            System.out.println("[1] Перевірка даних...");
            Thread.sleep(500);
        });
    }

    static Completable saveToDatabase() {
        return Completable.fromAction(() -> {
            System.out.println("[2] Збереження в БД...");
            Thread.sleep(500);
        });
    }

    static Single<String> generateToken() {
        return Single.fromCallable(() -> {
            System.out.println("[3] Генерація токена...");
            Thread.sleep(500);
            return "JWT-TOKEN-123";
        });
    }

    static class IOException extends Exception {
        public IOException(String message) { super(message); }
    }
}