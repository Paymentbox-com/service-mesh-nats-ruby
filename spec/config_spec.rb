# frozen_string_literal: true

RSpec.describe ServiceMeshNats::ClientSettings do
  it "applies defaults" do
    settings = described_class.parse({})
    expect(settings.url).to eq("nats://127.0.0.1:4222")
    expect(settings.name).to be_nil
    expect(settings.connect_timeout).to eq(5.0)
    expect(settings.request_timeout).to eq(30.0)
    expect(settings.connect_options).to eq(servers: ["nats://127.0.0.1:4222"], connect_timeout: 5.0)
  end

  it "parses every key" do
    settings = described_class.parse("url" => "nats://x:1", "name" => "n", "connect_timeout" => "1000", "request_timeout" => "250")
    expect([settings.url, settings.name, settings.connect_timeout, settings.request_timeout]).to eq(["nats://x:1", "n", 1.0, 0.25])
    expect(settings.connect_options).to eq(servers: ["nats://x:1"], connect_timeout: 1.0, name: "n")
  end

  it "parses deadline_offset, defaulting to 0" do
    expect(described_class.parse({}).deadline_offset).to eq(0)
    expect(described_class.parse("deadline_offset" => "0").deadline_offset).to eq(0)
    expect(described_class.parse("deadline_offset" => "50").deadline_offset).to eq(0.05)
  end

  %w[-1 05 5s].each do |value|
    it "rejects a deadline_offset of #{value.inspect}" do
      expect { described_class.parse("deadline_offset" => value) }.to raise_error(ServiceMeshNats::BadConfig)
    end
  end

  it "rejects a deadline_offset that is not less than request_timeout" do
    %w[250 300].each do |offset|
      expect { described_class.parse("request_timeout" => "250", "deadline_offset" => offset) }
        .to raise_error(ServiceMeshNats::BadConfig, /deadline_offset="#{offset}" must be less than request_timeout="250"/)
    end
  end

  it "treats an empty url as absent" do
    expect(described_class.parse("url" => "").url).to eq("nats://127.0.0.1:4222")
  end

  it "passes each server of a comma-separated url" do
    settings = described_class.parse("url" => "nats://a:1, nats://b:2,nats://c:3")
    expect(settings.connect_options[:servers]).to eq(["nats://a:1", "nats://b:2", "nats://c:3"])
  end

  it "rejects a non-numeric duration" do
    expect { described_class.parse("request_timeout" => "soon") }.to raise_error(ServiceMeshNats::BadConfig)
  end

  {
    "a unit" => "5s",
    "zero" => "0",
    "a negative value" => "-1",
    "a leading zero" => "05",
    "a fraction" => "1.5"
  }.each do |form, value|
    it "rejects a duration with #{form}" do
      expect { described_class.parse("request_timeout" => value) }.to raise_error(ServiceMeshNats::BadConfig, /whole number of milliseconds/)
    end
  end
end

RSpec.describe ServiceMeshNats::RuntimeSettings do
  it "applies defaults" do
    settings = described_class.parse("deployment_group" => "d")
    expect(settings.deployment_group).to eq("d")
    expect(settings.concurrency).to eq(Etc.nprocessors)
  end

  it "parses concurrency" do
    expect(described_class.parse("deployment_group" => "d", "concurrency" => "3").concurrency).to eq(3)
  end

  it "requires the deployment group" do
    expect { described_class.parse({}) }.to raise_error(ServiceMesh::NoDeploymentGroup)
  end

  it "rejects an empty deployment group" do
    expect { described_class.parse("deployment_group" => "") }.to raise_error(ServiceMesh::NoDeploymentGroup)
  end

  it "ignores connection keys" do
    settings = described_class.parse("deployment_group" => "d", "url" => "nats://x:1", "connect_timeout" => "later")
    expect(settings.deployment_group).to eq("d")
  end

  it "rejects non-numeric concurrency" do
    expect { described_class.parse("deployment_group" => "d", "concurrency" => "many") }.to raise_error(ServiceMeshNats::BadConfig)
  end

  it "rejects zero concurrency" do
    expect { described_class.parse("deployment_group" => "d", "concurrency" => "0") }.to raise_error(ServiceMeshNats::BadConfig)
  end

  it "rejects fractional concurrency" do
    expect { described_class.parse("deployment_group" => "d", "concurrency" => "1.5") }.to raise_error(ServiceMeshNats::BadConfig)
  end
end
