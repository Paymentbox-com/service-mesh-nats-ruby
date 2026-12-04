# frozen_string_literal: true

require "service_mesh"

require_relative "service_mesh_nats/version"
require_relative "service_mesh_nats/errors"
require_relative "service_mesh_nats/log"
require_relative "service_mesh_nats/config"
require_relative "service_mesh_nats/target"
require_relative "service_mesh_nats/header"
require_relative "service_mesh_nats/consumer_api"
require_relative "service_mesh_nats/jetstream_settings"
require_relative "service_mesh_nats/consumer"
require_relative "service_mesh_nats/delivery"
require_relative "service_mesh_nats/pull_loop"
require_relative "service_mesh_nats/client"
require_relative "service_mesh_nats/receiver"
require_relative "service_mesh_nats/runtime"

# NATS transport for the Service Mesh API Specification. The contract types
# and errors come from the service_mesh gem.
module ServiceMeshNats
end
