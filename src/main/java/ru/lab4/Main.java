package ru.lab4;

public final class Main {
    public static void main(String[] args) {
        int passed = 0;
        try {
            for (int number = 1; number <= 3; number++) {
                var result = ScenarioRunner.run(number);
                result.print();
                if (result.passed()) {
                    passed++;
                }
            }
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            System.err.println("Lab interrupted");
        }
        System.out.printf("%nPassed: %d/3%n", passed);
        System.exit(passed == 3 ? 0 : 1);
    }
}
