package com.databricks.zerobus;

import static org.junit.jupiter.api.Assertions.*;

import java.util.OptionalInt;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link ArrowStreamConfigurationOptions} and its builder's {@code createRetries}.
 */
public class ArrowStreamConfigurationOptionsTest {

  @Test
  void createRetriesIsUnsetByDefault() {
    assertEquals(OptionalInt.empty(), ArrowStreamConfigurationOptions.getDefault().createRetries());
  }

  @Test
  void createRetriesZeroIsSetAndDistinctFromUnset() {
    ArrowStreamConfigurationOptions options =
        ArrowStreamConfigurationOptions.builder().setCreateRetries(0).build();

    assertEquals(OptionalInt.of(0), options.createRetries());
    assertNotEquals(OptionalInt.empty(), options.createRetries());
  }

  @Test
  void createRetriesPositiveValueRoundTrips() {
    ArrowStreamConfigurationOptions options =
        ArrowStreamConfigurationOptions.builder().setCreateRetries(5).setRecoveryRetries(2).build();

    assertEquals(OptionalInt.of(5), options.createRetries());
    assertEquals(2, options.recoveryRetries());
  }

  @Test
  void createRetriesRejectsNegativeValues() {
    ArrowStreamConfigurationOptions.ArrowStreamConfigurationOptionsBuilder builder =
        ArrowStreamConfigurationOptions.builder();
    IllegalArgumentException ex =
        assertThrows(IllegalArgumentException.class, () -> builder.setCreateRetries(-1));
    assertEquals("createRetries must not be negative, got: -1", ex.getMessage());
  }
}
