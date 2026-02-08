package dev.jingsong.kafkaConnectSmts.common

import org.apache.kafka.connect.connector.ConnectRecord
import org.apache.kafka.connect.data.Schema

// we use recursive type bounds in generics, explained here: https://stackoverflow.com/questions/7385949/what-does-recursive-type-bound-in-generics-mean
sealed interface Lens {
    fun <R : ConnectRecord<R>> getSchema(r: R): Schema?
    fun <R : ConnectRecord<R>> getValue(r: R): Any?
    fun <R : ConnectRecord<R>> createNewRecord(r: R, schema: Schema?, value: Any?): R

    data object Key : Lens {
        override fun <R : ConnectRecord<R>> getValue(r: R): Any? = r.key()
        override fun <R : ConnectRecord<R>> getSchema(r: R): Schema? = r.keySchema()
        override fun <R : ConnectRecord<R>> createNewRecord(r: R, schema: Schema?, value: Any?): R {
            return r.newRecord(r.topic(), r.kafkaPartition(), schema, value, r.valueSchema(), r.value(), r.timestamp())
        }
    }

    data object Value : Lens {
        override fun <R : ConnectRecord<R>> getValue(r: R): Any? = r.value()
        override fun <R : ConnectRecord<R>> getSchema(r: R): Schema? = r.valueSchema()
        override fun <R : ConnectRecord<R>> createNewRecord(r: R, schema: Schema?, value: Any?): R {
            return r.newRecord(r.topic(), r.kafkaPartition(), r.keySchema(), r.key(), schema, value, r.timestamp())
        }
    }
}