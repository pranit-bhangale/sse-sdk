package io.github.sse.example;

import io.github.sse.example.config.StreamDataSeeder;
import io.github.sse.example.repository.StreamItemRepository;
import org.junit.jupiter.api.Test;
import org.springframework.boot.DefaultApplicationArguments;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class StreamDataSeederTest {

    @Test
    void seedsInitialDocumentsOnlyWhenCollectionIsEmpty() {
        final StreamItemRepository repository = mock(StreamItemRepository.class);
        final StreamDataSeeder seeder = new StreamDataSeeder(repository);

        when(repository.count()).thenReturn(0L);
        seeder.run(new DefaultApplicationArguments());
        verify(repository, times(1)).saveAll(argThat(items -> {
            int count = 0;
            for (final var _ : items) {
                count++;
            }
            return count == 3;
        }));

        when(repository.count()).thenReturn(3L);
        seeder.run(new DefaultApplicationArguments());
        verify(repository, times(1)).saveAll(any());
    }
}
