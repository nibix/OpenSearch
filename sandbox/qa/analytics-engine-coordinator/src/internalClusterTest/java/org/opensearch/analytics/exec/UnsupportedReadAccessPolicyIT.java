/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.analytics.exec;

import org.opensearch.index.security.IndexReadAccessPolicy;
import org.opensearch.index.security.ReadAccessPolicyProvider;
import org.opensearch.plugins.AccessPolicyProviderPlugin;
import org.opensearch.plugins.Plugin;
import org.opensearch.test.OpenSearchIntegTestCase;

/**
 * Verifies that the analytics engine rejects queries while document-level policies
 * ({@link IndexReadAccessPolicy.DocumentLevel}) or field value transformations
 * ({@link IndexReadAccessPolicy.FieldValueTransformations}) are in effect, as it does not support them yet.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.SUITE, numDataNodes = 1, numClientNodes = 0)
public class UnsupportedReadAccessPolicyIT extends ReadAccessPolicyIntegTestCase {

    private static final String INDEX = "analytics-unsupported-policies";

    private static volatile boolean documentLevelRestrictions;
    private static volatile boolean fieldValueTransformations;

    @Override
    protected Class<? extends Plugin> accessPolicyProviderPlugin() {
        return TestAccessPolicyProviderPlugin.class;
    }

    @Override
    public void setUp() throws Exception {
        super.setUp();
        documentLevelRestrictions = false;
        fieldValueTransformations = false;
        if (indexExists(INDEX) == false) {
            createAnalyticsIndex(INDEX, "{\"properties\":{\"tenant\":{\"type\":\"keyword\",\"low_cardinality\":true}}}");
            client().prepareIndex(INDEX).setSource("tenant", "red").get();
            refreshAndFlush(INDEX);
        }
    }

    public void testQueryWithoutRestrictionsSucceeds() {
        assertEquals(1, executePpl("source = " + INDEX).getRows().size());
    }

    public void testQueryIsRejectedWithDocumentLevelRestrictions() {
        documentLevelRestrictions = true;
        assertPplFailure("source = " + INDEX, "Document-level restrictions are not supported by the analytics engine");
    }

    public void testQueryIsRejectedWithFieldValueTransformations() {
        fieldValueTransformations = true;
        assertPplFailure("source = " + INDEX, "Field value transformations are not supported by the analytics engine");
    }

    public static class TestAccessPolicyProviderPlugin extends Plugin implements AccessPolicyProviderPlugin {
        @Override
        public ReadAccessPolicyProvider getReadAccessPolicyProvider() {
            return new TestReadAccessPolicyProvider() {
                @Override
                public boolean hasAnyDocumentLevelAccessPolicyRestrictions() {
                    return documentLevelRestrictions;
                }

                @Override
                public boolean hasAnyFieldValueTransformationPolicyRestrictions() {
                    return fieldValueTransformations;
                }
            };
        }
    }
}
