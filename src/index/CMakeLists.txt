# Index module: FAISS, TurboQuant, BM25 and sparse indexes, plus the optional
# CUDA and Metal backends.
gvdb_add_library(index
  SOURCES
    faiss/faiss_base.cpp
    faiss/faiss_flat.cpp
    faiss/faiss_hnsw.cpp
    faiss/faiss_ivf.cpp
    index_factory.cpp
    turboquant/turboquant_codec.cpp
    turboquant/turboquant_index.cpp
    turboquant/ivf_turboquant_index.cpp
    bm25_index.cpp
    sparse_index.cpp
  PUBLIC_DEPS
    gvdb::core
    # faiss/impl/HNSW.h includes <omp.h>, and the tests include the FAISS
    # wrappers in index/faiss.
    OpenMP::OpenMP_CXX
)

target_link_libraries(gvdb_index PUBLIC faiss)

if(GVDB_WITH_CUDA)
  target_sources(gvdb_index PRIVATE cuda/cuda_compute.cpp)
  target_compile_definitions(gvdb_index PUBLIC GVDB_HAS_CUDA=1)
  # With FAISS_ENABLE_GPU, faiss builds its GPU code as an object library
  # inside the faiss library itself, so linking faiss is enough.
  target_link_libraries(gvdb_index
    PRIVATE
      CUDA::cudart
      CUDA::cublas
  )
endif()

if(GVDB_WITH_METAL)
  target_sources(gvdb_index
    PRIVATE
      metal/metal_compute.mm
      metal/metal_flat_index.mm
  )
  target_compile_definitions(gvdb_index PUBLIC GVDB_HAS_METAL=1)
  target_link_libraries(gvdb_index PRIVATE gvdb::metal_cpp)
  # The Metal backend compiles its kernel source at run time from
  # <build>/kernels.
  add_custom_command(TARGET gvdb_index POST_BUILD
    COMMAND ${CMAKE_COMMAND} -E copy_if_different
      ${CMAKE_CURRENT_SOURCE_DIR}/metal/kernels/distance.metal
      ${PROJECT_BINARY_DIR}/kernels/distance.metal
  )
endif()
