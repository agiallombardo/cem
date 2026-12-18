# The local database: PostgreSQL 18 with TimescaleDB (Apache-2 edition) and pgvector from the base image,
# plus Apache AGE built from source. Azure PostgreSQL offers its own builds; this image is for Docker only.
ARG BASE=timescale/timescaledb:2.24.0-pg18-oss

FROM ${BASE} AS age
# Release tag PG18/v1.8.0-rc0 of apache/age (AGE names its releases "-rc0"), pinned by commit.
ARG AGE_COMMIT=e43dc1a12b78fba4acef9835b2b10379b8d243b4
RUN apk add --no-cache bison build-base flex git perl
RUN git init -q /age \
    && git -C /age fetch -q --depth 1 https://github.com/apache/age.git "$AGE_COMMIT" \
    && git -C /age checkout -q FETCH_HEAD \
    && make -C /age with_llvm=no \
    && make -C /age with_llvm=no DESTDIR=/out install

FROM ${BASE}
COPY --from=age /out/ /
COPY --chmod=755 010_age.sh /docker-entrypoint-initdb.d/010_age.sh
