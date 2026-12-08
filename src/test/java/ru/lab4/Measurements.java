package ru.lab4;

public final class Measurements {
    public static void main(String[] args) throws InterruptedException {
        for (int attempt = 0; attempt <= 5; attempt++) {
            System.out.println("Mandatory run " + attempt);
            for (int scenario = 1; scenario <= 3; scenario++) {
                ScenarioRunner.run(scenario).print();
            }
        }

        for (int receivers : new int[]{1, 2, 3, 4, 6}) {
            for (int attempt = 0; attempt <= 5; attempt++) {
                System.out.println("Experiment " + receivers + " receivers, run " + attempt);
                ScenarioRunner.runWithReceivers(receivers).print();
            }
        }
    }
}
