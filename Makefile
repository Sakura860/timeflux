MODULE_big = timeflux
OBJS = timeflux.o \
	predictor/src/timeflux_shmem.o \
	predictor/src/timeflux_guc.o \
	predictor/src/timeflux_init.o \
	predictor/src/timeflux_tick.o \
	predictor/src/timeflux_tick_og.o \
	predictor/src/timeflux_sql.o \
	predictor/src/timeflux_consumer.o \
	predictor/src/timeflux_collector.o \
	predictor/src/timeflux_collector_og.o \
	predictor/src/timeflux_compression_chooser.o \
	predictor/src/timeflux_holt_winters.o \
	predictor/src/timeflux_hot_table_lru.o \
	predictor/src/timeflux_predictor.o \
	predictor/src/timeflux_predictor_og.o \
	predictor/src/timeflux_advisor_batch.o \
	predictor/src/timeflux_advisor_partition.o \
	predictor/src/timeflux_advisor_table.o \
	storage/timeflux_storage_api.o \
	storage/tf_catalog.o \
	storage/tf_partition.o \
	storage/tf_lifecycle.o \
	storage/tf_storage.o \
	writer/tf_writer.o \
	writer/tf_wal.o \
	writer/tf_flush.o \
	tf_merge.o \
	mot/src/timeflux_mot_engine.o \
	mot/src/timeflux_mot_init.o \
	mot/src/timeflux_mot_init_og.o \
	mot/src/timeflux_mot_mirror_manager.o \
	mot/src/timeflux_mot_mirror_manager_og.o \
	mot/src/timeflux_mot_resource_guard.o \
	mot/src/timeflux_mot_resource_guard_og.o \
	mot/src/timeflux_mot_router.o \
	mot/src/timeflux_mot_router_og.o \
	mot/src/timeflux_mot_schema_syncer.o \
	mot/src/timeflux_mot_schema_syncer_og.o \
	mot/src/timeflux_mot_sql.o \
	mot/src/timeflux_mot_table_registry.o \
	mot/src/timeflux_mot_table_registry_og.o \
	mot/src/timeflux_mot_trigger.o \
	mot/src/timeflux_mot_trigger_og.o
EXTENSION = timeflux
DATA = timeflux--1.0.sql
REGRESS = timeflux

# Regression assets live under sql/timeflux.sql and expected/timeflux.out.

# 使用PostgreSQL/OpenGauss的构建基础设施
ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
top_builddir = ../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
override CPPFLAGS := $(filter-out -fPIE, $(CPPFLAGS)) -fPIC -DENABLE_NEON -Ipredictor/include -Istorage -Iwriter -Imot/include
override CFLAGS := $(filter-out -fPIE, $(CFLAGS)) -fPIC
override CXXFLAGS := $(CXXFLAGS) -std=c++17
TFP_BUNDLED_GCC  := /home/omm/openGauss/binarylibs/buildtools/gcc10.3/gcc
TFP_BUNDLED_DEPS := /home/omm/openGauss/binarylibs/buildtools/gcc10.3
ifneq ($(wildcard $(TFP_BUNDLED_GCC)/bin/g++),)
override CC  := $(TFP_BUNDLED_GCC)/bin/g++
override CXX := $(TFP_BUNDLED_GCC)/bin/g++
override LDFLAGS := $(LDFLAGS) -L$(TFP_BUNDLED_GCC)/lib64 -static-libstdc++
export LD_LIBRARY_PATH := $(TFP_BUNDLED_DEPS)/gmp/lib:$(TFP_BUNDLED_DEPS)/mpc/lib:$(TFP_BUNDLED_DEPS)/mpfr/lib:$(TFP_BUNDLED_DEPS)/isl/lib:$(LD_LIBRARY_PATH)
endif
endif
