package dev.jingsong.kafkaConnectSmts.clonefield

import dev.jingsong.kafkaConnectSmts.common.Lens
import org.apache.kafka.common.cache.LRUCache
import org.apache.kafka.common.cache.SynchronizedCache
import org.apache.kafka.connect.connector.ConnectRecord
import org.apache.kafka.connect.data.Schema
import org.apache.kafka.connect.data.SchemaBuilder
import org.apache.kafka.connect.data.Struct
import org.apache.kafka.connect.errors.DataException

internal fun <R : ConnectRecord<R>> keyCloneField(cfg: Config): (R) -> R = recordTransformer(cfg, Lens.Key)
internal fun <R : ConnectRecord<R>> valueCloneField(cfg: Config): (R) -> R = recordTransformer(cfg, Lens.Value)

private fun <R : ConnectRecord<R>> recordTransformer(cfg: Config, lens: Lens): (R) -> R {
    val schemaCache = SynchronizedCache(LRUCache<Schema, Schema>(CACHE_SIZE))
    return { record ->
        val schema = lens.getSchema(record) ?: throw DataException("Cannot apply without schema")
        val value = lens.getValue(record) ?: throw DataException("Cannot apply without value")
        val originalVal: Struct = value as Struct
        val updatedSchema =
            schemaCache.get(schema) ?: buildUpdatedSchema(schema, cfg).also { schemaCache.put(schema, it) }
        val updatedVal = Struct(updatedSchema).apply {
            originalVal.schema().fields().forEach { put(it, originalVal[it]) }
            put(cfg.to, originalVal[cfg.from])
        }
        lens.createNewRecord(record, updatedSchema, updatedVal)
    }
}

private fun buildUpdatedSchema(original: Schema, cfg: Config): Schema {
    if (original.type() != Schema.Type.STRUCT) {
        throw DataException(
            "you are cloning fields on a struct, but the schema you had passed has type: ${original.type()}"
        )
    }

    val builder = SchemaBuilder.struct()
        .name(original.name())
        .version(original.version())
        .doc(original.doc())

    original.fields().forEach { builder.field(it.name(), it.schema()) }
    builder.field(cfg.to, original.field(cfg.from).schema())

    return builder.build()
}