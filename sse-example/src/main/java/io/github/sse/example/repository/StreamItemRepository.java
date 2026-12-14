package io.github.sse.example.repository;

import io.github.sse.example.model.StreamItem;
import org.springframework.data.mongodb.repository.MongoRepository;

import java.util.List;
import java.util.Optional;

public interface StreamItemRepository extends MongoRepository<StreamItem, String> {

    Optional<StreamItem> findTopByStreamKeyOrderBySequenceDesc(String streamKey);

    List<StreamItem> findTop25ByOrderByUpdatedAtDesc();
}
