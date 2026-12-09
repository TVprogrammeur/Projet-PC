package prodcons.v6;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

import prodcons.Consumer;
import prodcons.Producer;

public class TestProdCons {

    public static void main(String[] args) throws IOException, InterruptedException {
        // ---- 1. Lecture des options ----
        Properties properties = new Properties();
        try (InputStream in = TestProdCons.class.getClassLoader().getResourceAsStream("options.xml")) {
            if (in == null) {
                throw new IllegalStateException(
                    "options.xml introuvable (attendu dans le même package que TestProdCons)");
            }
            properties.loadFromXML(in);
        }

        int nProd    = Integer.parseInt(properties.getProperty("nProd"));
        int nCons    = Integer.parseInt(properties.getProperty("nCons"));
        int bufSz    = Integer.parseInt(properties.getProperty("bufSz"));
        int prodTime = Integer.parseInt(properties.getProperty("prodTime"));
        int consTime = Integer.parseInt(properties.getProperty("consTime"));
        int minProd  = Integer.parseInt(properties.getProperty("minProd"));
        int maxProd  = Integer.parseInt(properties.getProperty("maxProd"));
        int maxK     = Integer.parseInt(properties.getProperty("maxK", "5"));
        int maxN     = Integer.parseInt(properties.getProperty("maxN", "3"));

        // Un consommateur reste bloqué après avoir pris un exemplaire. Même avec
        // get(k), k peut valoir 1 : dans le pire cas chaque consommateur ne prend
        // qu'un exemplaire, il faut donc au moins maxN consommateurs.
        if (maxN > nCons)
            throw new IllegalArgumentException("maxN (" + maxN + ") > nCons (" + nCons + ") : interblocage");

        ProdConsBuffer buffer = new ProdConsBuffer(bufSz);

        List<Producer> producers = new ArrayList<>();
        List<Consumer> consumers = new ArrayList<>();
        for (int i = 0; i < nProd; i++)
            producers.add(new Producer(buffer, prodTime, minProd, maxProd, i+1, maxN));
        for (int i = 0; i < nCons; i++) {
            Consumer c = new Consumer(buffer, consTime, i+1, maxK);
            consumers.add(c);
        }

        List<Thread> all = new ArrayList<>();
        all.addAll(producers);
        all.addAll(consumers);
        Collections.shuffle(all);

        long start = System.currentTimeMillis();
        all.forEach(Thread::start);

        // Attendre la fin des producteurs
        for (Producer p : producers) p.join();

        // n est aléatoire : le nombre d'exemplaires n'est connu qu'à la fin.
        // put(m, n) ne rend la main qu'une fois les n exemplaires consommés.
        int expected = 0;
        for (Producer p : producers) expected += p.getNExemplaires();

        // Attendre que les consommateurs vident le buffer. Avec get(k), un
        // consommateur peut rester bloqué s'il reste moins de k messages :
        // on s'arrête donc si plus rien ne bouge pendant 500 ms.
        int last = -1;
        long lastChange = System.currentTimeMillis();
        while (buffer.totcons() != expected) {
            int now = buffer.totcons();
            if (now != last) {
                last = now;
                lastChange = System.currentTimeMillis();
            } else if (System.currentTimeMillis() - lastChange > 500) {
                break;
            }
            Thread.sleep(10);
        }

        long elapsed = System.currentTimeMillis() - start;

        consumers.forEach(Thread::interrupt);

        System.out.println("---------------------------------------");
        System.out.println("Exemplaires attendus : " + expected);
        System.out.println("Messages déposés   : " + buffer.totmsg());
        System.out.println("Messages retirés   : " + buffer.totcons());
        System.out.println("Restant au buffer  : " + buffer.nmsg());
        System.out.println("Taille du buffer   : " + bufSz + ", k max : " + maxK + ", n max : " + maxN);
        System.out.println("Temps d'exécution  : " + elapsed + " ms");
        System.out.println(expected == buffer.totmsg() ? "OK : aucun message perdu"
                                                       : "ERREUR : messages perdus");
        System.out.println(expected == buffer.totcons() ? "OK : tous les exemplaires consommés"
                                                        : "ERREUR : exemplaires non consommés");
    }

}