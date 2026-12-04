# frozen_string_literal: true

require "time"

RSpec.describe "reserved metadata keys", :nats do
  let(:echo) { ServiceMesh::Target.new(segments: %w[test echo], kind: :route) }
  let(:event) { ServiceMesh::Target.new(segments: %w[test event], kind: :topic) }
  let(:map) { ServiceMesh::ServiceMap.new }
  let(:config) { nats_config }
  let(:quiet) { Logger.new(File::NULL) }

  after do
    (@runtimes || []).each { |runtime| runtime.stop(3) }
    (@closers || []).each(&:close)
  end

  def serve(endpoints: [], subscribers: [])
    client = ServiceMeshNats::Client.new(config, map)
    runtime = ServiceMeshNats::Runtime.new(client, config.merge("deployment_group" => "test"),
      endpoints: endpoints, subscribers: subscribers, logger: quiet)
    runtime.start
    (@runtimes ||= []) << runtime
    runtime
  end

  def client(client_config = config)
    new_client = ServiceMeshNats::Client.new(client_config, map)
    (@closers ||= []) << new_client
    new_client
  end

  def raw_connection
    connection = NATS::IO::Client.new
    connection.connect(servers: [nats_server_url])
    (@closers ||= []) << connection
    connection
  end

  it "gives a request's handler Mesh-Timeout and a Mesh-Deadline from it" do
    seen = Queue.new
    serve(endpoints: [ServiceMesh::Endpoint.new(target: echo, handler: lambda { |message|
      seen << message.metadata
      ServiceMesh::Message.new(target: echo)
    })])

    sent = Time.now
    client(config.merge("request_timeout" => "2000")).request(ServiceMesh::Message.new(target: echo))
    metadata = seen.pop(timeout: 3)

    expect(metadata[ServiceMesh::TIMEOUT_KEY]).to eq("2000")
    deadline = Time.iso8601(metadata[ServiceMesh::DEADLINE_KEY])
    expect(deadline).to be_within(0.1).of(sent + 2)
  end

  it "sends Mesh-Deadline-Offset on each request, from the call's setting over the client's" do
    headers = Queue.new
    connection = raw_connection
    connection.subscribe("test.echo") do |msg|
      headers << msg.header
      msg.respond("")
    end
    connection.flush

    client.request(ServiceMesh::Message.new(target: echo))
    offset_client = client(config.merge("deadline_offset" => "50"))
    offset_client.request(ServiceMesh::Message.new(target: echo))
    offset_client.request(ServiceMesh::Message.new(target: echo), {"deadline_offset" => "20"})

    sent = 3.times.map { headers.pop(timeout: 3)[ServiceMesh::DEADLINE_OFFSET_KEY] }
    expect(sent).to eq(%w[0 50 20])
  end

  {
    "without Mesh-Deadline-Offset" => [nil, 2],
    "with Mesh-Deadline-Offset" => ["500", 1.5],
    "with a Mesh-Deadline-Offset that does not parse" => ["soon", 2]
  }.each do |form, (offset, seconds)|
    it "sets a request's Mesh-Deadline #{form}" do
      seen = Queue.new
      serve(endpoints: [ServiceMesh::Endpoint.new(target: echo, handler: lambda { |message|
        seen << message.metadata
        ServiceMesh::Message.new(target: echo)
      })])

      header = {ServiceMesh::TIMEOUT_KEY => "2000"}
      header[ServiceMesh::DEADLINE_OFFSET_KEY] = offset if offset
      sent = Time.now
      raw_connection.request_msg(NATS::Msg.new(subject: "test.echo", header: header, data: ""), timeout: 3)

      deadline = Time.iso8601(seen.pop(timeout: 3)[ServiceMesh::DEADLINE_KEY])
      expect(deadline).to be_within(0.1).of(sent + seconds)
    end
  end

  describe "a request with deadline:" do
    def listen
      headers = Queue.new
      connection = raw_connection
      connection.subscribe("test.echo") do |msg|
        headers << msg.header
        msg.respond("")
      end
      connection.flush
      headers
    end

    it "sends the time left before a deadline sooner than request_timeout as Mesh-Timeout" do
      headers = listen
      client.request(ServiceMesh::Message.new(target: echo), deadline: Time.now + 0.5)

      expect(Integer(headers.pop(timeout: 3)[ServiceMesh::TIMEOUT_KEY])).to be_between(400, 500)
    end

    it "raises NATS::Timeout without sending when the deadline leaves no more than deadline_offset" do
      headers = listen
      offset_client = client(config.merge("deadline_offset" => "600"))

      expect { offset_client.request(ServiceMesh::Message.new(target: echo), deadline: Time.now + 0.5) }
        .to raise_error(NATS::Timeout, /left is no more than deadline_offset=600/)
      raw_connection.flush
      expect(headers).to be_empty
    end

    it "raises NATS::Timeout without sending when the deadline has passed" do
      headers = listen

      expect { client.request(ServiceMesh::Message.new(target: echo), deadline: Time.now - 1) }
        .to raise_error(NATS::Timeout, /0ms left is no more than deadline_offset=0/)
      raw_connection.flush
      expect(headers).to be_empty
    end
  end

  it "gives a subscriber no Mesh-Deadline for a published Mesh-Timeout" do
    seen = Queue.new
    serve(subscribers: [ServiceMesh::Subscriber.new(target: event, handler: ->(message) { seen << message.metadata })])

    client.publish(ServiceMesh::Message.new(target: event, metadata: {ServiceMesh::TIMEOUT_KEY => "2000"}))

    expect(seen.pop(timeout: 3)).not_to have_key(ServiceMesh::DEADLINE_KEY)
  end

  it "copies a request's Mesh-Message-Id to Nats-Msg-Id" do
    headers = Queue.new
    connection = raw_connection
    connection.subscribe("test.echo") do |msg|
      headers << msg.header
      msg.respond("")
    end
    connection.flush

    client.request(ServiceMesh::Message.new(target: echo, metadata: {ServiceMesh::MESSAGE_ID_KEY => "id-1"}))

    expect(headers.pop(timeout: 3)["Nats-Msg-Id"]).to eq("id-1")
  end

  it "copies a publish's Mesh-Message-Id to Nats-Msg-Id" do
    headers = Queue.new
    connection = raw_connection
    connection.subscribe("test.event") { |msg| headers << msg.header }
    connection.flush

    client.publish(ServiceMesh::Message.new(target: event, metadata: {ServiceMesh::MESSAGE_ID_KEY => "id-1"}))

    expect(headers.pop(timeout: 3)["Nats-Msg-Id"]).to eq("id-1")
  end

  it "gives a handler Nats-Msg-Id as Mesh-Message-Id over a different Mesh-Message-Id" do
    seen = Queue.new
    serve(subscribers: [ServiceMesh::Subscriber.new(target: event, handler: ->(message) { seen << message.metadata })])

    raw_connection.publish_msg(NATS::Msg.new(subject: "test.event", data: "",
      header: {"Nats-Msg-Id" => "native-id", ServiceMesh::MESSAGE_ID_KEY => "stale-id"}))

    expect(seen.pop(timeout: 3)[ServiceMesh::MESSAGE_ID_KEY]).to eq("native-id")
  end

  it "delivers a publish carrying both IDs with Mesh-Message-Id's value in both" do
    seen = Queue.new
    serve(subscribers: [ServiceMesh::Subscriber.new(target: event, handler: ->(message) { seen << message.metadata })])

    client.publish(ServiceMesh::Message.new(target: event,
      metadata: {ServiceMesh::MESSAGE_ID_KEY => "mesh-id", "Nats-Msg-Id" => "native-id"}))

    metadata = seen.pop(timeout: 3)
    expect([metadata[ServiceMesh::MESSAGE_ID_KEY], metadata["Nats-Msg-Id"]]).to eq(%w[mesh-id mesh-id])
  end
end
