// medium_task: a moderate CPU workload for exercising the scheduler's
// command+image execution path (needs a JRE in the task's image).
//
// Sorts a large array of random integers and reports timing — heavier than
// light_task, lighter than heavy_task, with a size tunable via argv[0].
//
// Compile and run:
//   javac medium_task.java
//   java MediumTask [size]      (default size = 5,000,000)

import java.util.Arrays;
import java.util.Random;

class MediumTask {
    public static void main(String[] args) {
        int size = 5_000_000;
        if (args.length > 0) {
            try {
                size = Integer.parseInt(args[0]);
            } catch (NumberFormatException e) {
                // keep default
            }
        }

        Random rng = new Random(42);
        int[] data = new int[size];
        for (int i = 0; i < size; i++) {
            data[i] = rng.nextInt();
        }

        long start = System.nanoTime();
        Arrays.sort(data);
        double elapsedSec = (System.nanoTime() - start) / 1_000_000_000.0;

        long checksum = 0;
        for (int i = 0; i < data.length; i += Math.max(1, data.length / 1000)) {
            checksum += data[i];
        }

        System.out.printf(
            "medium_task: sorted %d ints in %.3fs (sample checksum=%d)%n",
            size, elapsedSec, checksum
        );
    }
}
