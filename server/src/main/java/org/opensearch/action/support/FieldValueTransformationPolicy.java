/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.action.support;

import org.opensearch.common.annotation.ExperimentalApi;
import org.opensearch.index.mapper.FieldValueTransformation;

import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;

/**
 * Field-value transformations for one concrete index and read request. A policy returned by
 * {@link ReadAccessPolicyProvider#getFieldValueTransformationPolicy(String)} must retain any request-specific
 * authorization information it needs. Its methods must not depend on the calling thread's context, so the policy can
 * be used later on another thread during the same request. Transformations may be computed when the policy is created
 * or when its methods are called.
 */
@ExperimentalApi
public interface FieldValueTransformationPolicy {

    /** A policy with no field masking rules. */
    static FieldValueTransformationPolicy unrestricted() {
        return new FieldValueTransformationPolicy() {
            @Override
            public FieldValueTransformation resolve(String mappedLeafField) {
                return FieldValueTransformation.none();
            }

            @Override
            public Map<String, FieldValueTransformation> resolve(Set<String> mappedLeafFields) {
                return new AbstractMap<>() {
                    @Override
                    public Set<Entry<String, FieldValueTransformation>> entrySet() {
                        return new AbstractSet<>() {
                            @Override
                            public Iterator<Entry<String, FieldValueTransformation>> iterator() {
                                Iterator<String> fields = mappedLeafFields.iterator();
                                return new Iterator<>() {
                                    @Override
                                    public boolean hasNext() {
                                        return fields.hasNext();
                                    }

                                    @Override
                                    public Entry<String, FieldValueTransformation> next() {
                                        return Map.entry(fields.next(), FieldValueTransformation.none());
                                    }
                                };
                            }

                            @Override
                            public int size() {
                                return mappedLeafFields.size();
                            }
                        };
                    }

                    @Override
                    public FieldValueTransformation get(Object key) {
                        return mappedLeafFields.contains(key) ? FieldValueTransformation.none() : null;
                    }

                    @Override
                    public boolean containsKey(Object key) {
                        return mappedLeafFields.contains(key);
                    }

                    @Override
                    public int size() {
                        return mappedLeafFields.size();
                    }
                };
            }
        };
    }

    /**
     * Resolves the transformation for a fully qualified mapped leaf field, including any dotted object path.
     * Returns {@link FieldValueTransformation.None} when the field is not masked.
     */
    FieldValueTransformation resolve(String mappedLeafField);

    /**
     * Resolves every supplied fully qualified mapped leaf field. The result contains exactly the fields in
     * {@code mappedLeafFields}, including unmasked fields with a {@link FieldValueTransformation.None} value.
     * Each value is non-null and represents the same transformation as {@link #resolve(String)} for that field.
     * The returned map may be backed by the supplied set, which must not be modified while the map is in use.
     */
    Map<String, FieldValueTransformation> resolve(Set<String> mappedLeafFields);
}
