package genomicpipeline.processingservice.pipeline;

import org.springframework.stereotype.Component;

import java.util.Set;

/**
 * Genomic tests the (simulated) laboratory supports. An order for any other
 * code is a permanent failure: retrying it can never succeed.
 * The experiment runner uses the same codes.
 */
@Component
public class TestCatalogue {

    public static final Set<String> SUPPORTED_TEST_CODES = Set.of(
            "GEN-WGS",          // whole genome sequencing
            "GEN-WES",          // whole exome sequencing
            "GEN-BRCA",         // BRCA1/BRCA2 panel
            "GEN-CFTR",         // cystic fibrosis panel
            "GEN-PGX",          // pharmacogenomics panel
            "GEN-ONCO"          // solid tumour panel
    );

    public boolean isSupported(String testCode) {
        return testCode != null && SUPPORTED_TEST_CODES.contains(testCode);
    }
}
