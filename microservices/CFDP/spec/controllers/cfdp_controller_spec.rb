# encoding: ascii-8bit

# Copyright 2025 OpenC3, Inc.
# All Rights Reserved.
#
# Licensed for Evaluation and Educational Use
#
# This file may only be used commercially under the terms of a commercial license
# purchased from OpenC3, Inc.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.
#
# The development of this software was funded in-whole or in-part by Sandia National Laboratories.
# See https://github.com/OpenC3/openc3-cosmos-cfdp/pull/12 for details

require 'rails_helper'

$orig_cfdp_user = $cfdp_user

RSpec.describe CfdpController, type: :controller do
  before(:each) do
    @mock_user = double("CfdpUser")
    @mock_transaction = double("CfdpTransaction")
    allow(@mock_transaction).to receive(:id).and_return("1__123")
    $cfdp_user = @mock_user

    # Setup authorization mock
    allow(controller).to receive(:check_authorization).and_return(true)
    allow(controller).to receive(:authorization).and_return(true)
  end

  after(:each) do
    $cfdp_user = $orig_cfdp_user
  end

  describe "PUT requests" do
    it "handles put request successfully" do
      params = {
        destination_entity_id: "2",
        destination_file_name: "dest.txt",
        source_file_name: "source.txt",
        controller: "cfdp",
        action: "put"
      }

      # Expect CfdpUser to be called with proper parameters
      expect(@mock_user).to receive(:start_source_transaction).with(
        ActionController::Parameters.new(params)
      ).and_return(@mock_transaction)

      post :put, params: params

      expect(response).to have_http_status(:success)
      expect(response.body).to eq("1__123")
    end

    it "requires destination_entity_id" do
      post :put, params: {}

      expect(response).to have_http_status(:bad_request)
      expect(JSON.parse(response.body)["message"]).to include("destination_entity_id")
    end

    it "handles errors" do
      allow(@mock_user).to receive(:start_source_transaction).and_raise("Test error")

      post :put, params: { destination_entity_id: "2" }

      expect(response).to have_http_status(:internal_server_error)
      expect(JSON.parse(response.body)["message"]).to include("Test error")
    end
  end

  describe "PUT_DIR requests" do
    before(:each) do
      @mock_transaction1 = double("CfdpTransaction1")
      @mock_transaction2 = double("CfdpTransaction2")
      allow(@mock_transaction1).to receive(:id).and_return("1__123")
      allow(@mock_transaction2).to receive(:id).and_return("1__124")

      # Mock the CfdpMib.list_directory_files method
      allow(CfdpMib).to receive(:list_directory_files).and_yield("test_dir/file1.txt").and_yield("test_dir/file2.txt")
    end

    it "handles put_dir request successfully" do
      params = {
        destination_entity_id: "2",
        source_directory_name: "test_dir",
        controller: "cfdp",
        action: "put_dir"
      }

      # Expect start_source_transaction to be called twice (once for each file)
      expect(@mock_user).to receive(:start_source_transaction).twice do |args|
        expect(args[:destination_entity_id]).to eq("2")
        expect(args[:source_file_name]).to match(/test_dir\/file[12]\.txt/)
        expect(args[:destination_file_name]).to match(/test_dir\/file[12]\.txt/)
        expect(args).not_to have_key(:source_directory_name)
      end.and_return(@mock_transaction1, @mock_transaction2)

      post :put_dir, params: params

      expect(response).to have_http_status(:success)
      parsed_response = JSON.parse(response.body)
      expect(parsed_response).to contain_exactly("1__123", "1__124")
    end

    it "requires destination_entity_id and source_directory_name" do
      post :put_dir, params: { destination_entity_id: "2" }

      expect(response).to have_http_status(:bad_request)
      expect(JSON.parse(response.body)["message"]).to include("source_directory_name")
    end

    it "requires destination_entity_id" do
      post :put_dir, params: { source_directory_name: "test_dir" }

      expect(response).to have_http_status(:bad_request)
      expect(JSON.parse(response.body)["message"]).to include("destination_entity_id")
    end

    it "handles empty directory" do
      allow(CfdpMib).to receive(:list_directory_files) # No yield calls

      params = {
        destination_entity_id: "2",
        source_directory_name: "empty_dir",
        controller: "cfdp",
        action: "put_dir"
      }

      expect(@mock_user).not_to receive(:start_source_transaction)

      post :put_dir, params: params

      expect(response).to have_http_status(:success)
      expect(JSON.parse(response.body)).to eq([])
    end

    it "handles errors from list_directory_files" do
      allow(CfdpMib).to receive(:list_directory_files).and_raise("Directory access error")

      post :put_dir, params: { destination_entity_id: "2", source_directory_name: "test_dir" }

      expect(response).to have_http_status(:internal_server_error)
      expect(JSON.parse(response.body)["message"]).to include("Directory access error")
    end

    it "handles errors from start_source_transaction" do
      expect(@mock_user).to receive(:start_source_transaction).and_raise("Transaction error")

      post :put_dir, params: { destination_entity_id: "2", source_directory_name: "test_dir" }

      expect(response).to have_http_status(:internal_server_error)
      expect(JSON.parse(response.body)["message"]).to include("Transaction error")
    end

    it "passes through additional parameters" do
      params = {
        destination_entity_id: "2",
        source_directory_name: "test_dir",
        transmission_mode: "ACKNOWLEDGED",
        closure_requested: "true",
        controller: "cfdp",
        action: "put_dir"
      }

      expect(@mock_user).to receive(:start_source_transaction).twice do |args|
        expect(args[:transmission_mode]).to eq("ACKNOWLEDGED")
        expect(args[:closure_requested]).to eq("true")
      end.and_return(@mock_transaction1, @mock_transaction2)

      post :put_dir, params: params

      expect(response).to have_http_status(:success)
    end
  end

  describe "CANCEL requests" do
    it "handles cancel request successfully" do
      params = { action: "cancel", controller: "cfdp", transaction_id: "1__123"  }

      # Expect CfdpUser to be called with proper parameters
      expect(@mock_user).to receive(:cancel).with(
        ActionController::Parameters.new(params)
      ).and_return(@mock_transaction)
      allow(@mock_transaction).to receive(:state).and_return("CANCELED")

      post :cancel, params: params

      expect(response).to have_http_status(:success)
      expect(response.body).to eq("1__123")
    end

    it "handles transactions that are not canceled" do
      params = { action: "cancel", controller: "cfdp", transaction_id: "1__123"  }

      expect(@mock_user).to receive(:cancel).with(
        ActionController::Parameters.new(params)
      ).and_return(@mock_transaction)
      allow(@mock_transaction).to receive(:state).and_return("FINISHED")

      post :cancel, params: params

      expect(response).to have_http_status(:success)
      expect(response.body).to eq("null")
    end

    it "requires transaction_id" do
      post :cancel, params: {}

      expect(response).to have_http_status(:bad_request)
    end

    it "handles transaction not found" do
      allow(@mock_user).to receive(:cancel).and_return(nil)

      post :cancel, params: { transaction_id: "1__123" }

      expect(response).to have_http_status(:not_found)
      expect(JSON.parse(response.body)["message"]).to include("not found")
    end

    it "handles errors" do
      allow(@mock_user).to receive(:cancel).and_raise("Test error")

      post :cancel, params: { transaction_id: "1__123" }

      expect(response).to have_http_status(:internal_server_error)
      expect(JSON.parse(response.body)["message"]).to include("Test error")
    end
  end

  describe "SUSPEND requests" do
    it "handles suspend request successfully" do
      params = { transaction_id: "1__123", controller: "cfdp", action: "suspend" }

      # Expect CfdpUser to be called with proper parameters
      expect(@mock_user).to receive(:suspend).with(
        ActionController::Parameters.new(params)
      ).and_return(@mock_transaction)
      allow(@mock_transaction).to receive(:state).and_return("SUSPENDED")

      post :suspend, params: params

      expect(response).to have_http_status(:success)
      expect(response.body).to eq("1__123")
    end

    it "handles suspend request that do not suspend" do
      params = { transaction_id: "1__123", controller: "cfdp", action: "suspend" }

      # Expect CfdpUser to be called with proper parameters
      expect(@mock_user).to receive(:suspend).with(
        ActionController::Parameters.new(params)
      ).and_return(@mock_transaction)
      allow(@mock_transaction).to receive(:state).and_return("FINISHED")

      post :suspend, params: params

      expect(response).to have_http_status(:success)
      expect(response.body).to eq("null")
    end

    it "requires transaction_id" do
      post :suspend, params: {}

      expect(response).to have_http_status(:bad_request)
    end

    it "handles transaction not found" do
      allow(@mock_user).to receive(:suspend).and_return(nil)

      post :suspend, params: { transaction_id: "1__123" }

      expect(response).to have_http_status(:not_found)
      expect(JSON.parse(response.body)["message"]).to include("not found")
    end
  end

  describe "RESUME requests" do
    it "handles resume request successfully" do
      params = { action: "resume", controller: "cfdp", transaction_id: "1__123" }

      # Expect CfdpUser to be called with proper parameters
      expect(@mock_user).to receive(:resume).with(
        ActionController::Parameters.new(params)
      ).and_return(@mock_transaction)
      allow(@mock_transaction).to receive(:state).and_return("ACTIVE")

      post :resume, params: params

      expect(response).to have_http_status(:success)
      expect(response.body).to eq("1__123")
    end

    it "handles resume requests that do not resume" do
      params = { action: "resume", controller: "cfdp", transaction_id: "1__123" }

      # Expect CfdpUser to be called with proper parameters
      expect(@mock_user).to receive(:resume).with(
        ActionController::Parameters.new(params)
      ).and_return(@mock_transaction)
      allow(@mock_transaction).to receive(:state).and_return("FINISHED")

      post :resume, params: params

      expect(response).to have_http_status(:success)
      expect(response.body).to eq("null")
    end

    it "requires transaction_id" do
      post :resume, params: {}

      expect(response).to have_http_status(:bad_request)
    end

    it "handles transaction not found" do
      allow(@mock_user).to receive(:resume).and_return(nil)

      post :resume, params: { transaction_id: "1__123" }

      expect(response).to have_http_status(:not_found)
      expect(JSON.parse(response.body)["message"]).to include("not found")
    end
  end

  describe "REPORT requests" do
    it "handles report request successfully" do
      params = { transaction_id: "1__123", controller: "cfdp", action: "report" }

      # Expect CfdpUser to be called with proper parameters
      expect(@mock_user).to receive(:report).with(
        ActionController::Parameters.new(params)
      ).and_return(@mock_transaction)

      post :report, params: params

      expect(response).to have_http_status(:success)
      expect(response.body).to eq("1__123")
    end

    it "requires transaction_id" do
      post :report, params: {}

      expect(response).to have_http_status(:bad_request)
    end

    it "handles transaction not found" do
      allow(@mock_user).to receive(:report).and_return(nil)

      post :report, params: { transaction_id: "1__123" }

      expect(response).to have_http_status(:not_found)
      expect(JSON.parse(response.body)["message"]).to include("not found")
    end
  end

  describe "DIRECTORY_LISTING requests" do
    it "handles directory listing request successfully" do
      params = {
        remote_entity_id: "2",
        directory_name: "test_dir",
        directory_file_name: "result.txt",
        controller: "cfdp",
        action: "directory_listing"
      }

      # Expect CfdpUser to be called with proper parameters
      expect(@mock_user).to receive(:start_directory_listing).with(
        ActionController::Parameters.new(params)
      ).and_return(@mock_transaction)

      post :directory_listing, params: params

      expect(response).to have_http_status(:success)
      expect(response.body).to eq("1__123")
    end

    it "requires remote_entity_id, directory_name and directory_file_name" do
      post :directory_listing, params: {}

      expect(response).to have_http_status(:bad_request)
      expect(JSON.parse(response.body)["message"]).to include("missing")
    end
  end

  describe "SUBSCRIBE requests" do
    before(:each) do
      allow(CfdpTopic).to receive(:subscribe_indications).and_return("0-0")
    end

    it "handles subscribe request successfully" do
      post :subscribe

      expect(response).to have_http_status(:success)
      expect(response.body).to eq("0-0")
    end

    it "handles errors" do
      allow(CfdpTopic).to receive(:subscribe_indications).and_raise("Test error")

      post :subscribe

      expect(response).to have_http_status(:internal_server_error)
      expect(JSON.parse(response.body)["message"]).to include("Test error")
    end
  end

  describe "INDICATIONS requests" do
    before(:each) do
      @indications = {
        continuation: "1-1",
        indications: [
          {
            "time" => Time.now.to_nsec_from_epoch,
            "indication_type" => "Transaction-Finished",
            "transaction_id" => "1__123",
            "condition_code" => "NO_ERROR"
          }
        ]
      }
      allow(CfdpTopic).to receive(:read_indications).and_return(@indications)
    end

    it "gets indications for all transactions" do
      get :indications

      expect(response).to have_http_status(:success)
      parsed = JSON.parse(response.body)
      expect(parsed["continuation"]).to eq("1-1")
      expect(parsed["indications"]).to be_an(Array)
      expect(parsed["indications"].length).to eq(1)
    end

    it "gets indications for a specific transaction" do
      get :indications, params: { transaction_id: "1__123" }

      expect(response).to have_http_status(:success)
      expect(CfdpTopic).to have_received(:read_indications).with(
        hash_including(transaction_id: "1__123")
      )
    end

    it "handles errors" do
      allow(CfdpTopic).to receive(:read_indications).and_raise("Test error")

      get :indications

      expect(response).to have_http_status(:internal_server_error)
      expect(JSON.parse(response.body)["message"]).to include("Test error")
    end
  end

  describe "TRANSACTIONS requests" do
    before(:each) do
      @transactions = {
        "1__123" => @mock_transaction,
        "1__124" => @mock_transaction
      }

      allow(CfdpMib).to receive(:transactions).and_return(@transactions)
      allow(CfdpMib).to receive(:cleanup_old_transactions)

      allow(@mock_transaction).to receive(:as_json).and_return({"id" => "1__123", "state" => "ACTIVE"})
      allow(@mock_transaction).to receive(:transaction_status).and_return("ACTIVE")
      allow(@mock_transaction).to receive(:id).and_return("1__123")
    end

    it "gets all transactions" do
      get :transactions

      expect(response).to have_http_status(:success)

      parsed = JSON.parse(response.body)
      expect(parsed).to be_an(Array)
      expect(parsed.length).to eq(2)
    end

    it "gets only active transactions" do
      get :transactions, params: { active: "true" }

      expect(response).to have_http_status(:success)

      parsed = JSON.parse(response.body)
      expect(parsed).to be_an(Array)
      expect(parsed.length).to eq(2)
    end

    it "handles errors" do
      allow(CfdpMib).to receive(:transactions).and_raise("Test error")

      get :transactions

      expect(response).to have_http_status(:internal_server_error)
      expect(JSON.parse(response.body)["message"]).to include("Test error")
    end
  end

  describe "INFO requests" do
    before(:each) do
      @orig_bucket_env = ENV['OPENC3_CONFIG_BUCKET']
      ENV['OPENC3_CONFIG_BUCKET'] = 'config'
      allow(CfdpMib).to receive(:source_entity_id).and_return(1)
      allow(CfdpMib).to receive(:entities).and_return({ 1 => {}, 2 => {}, 3 => {} })
      allow(CfdpMib).to receive(:root_path).and_return('/DEFAULT/targets_modified/CFDP/tmp')
    end

    after(:each) do
      ENV['OPENC3_CONFIG_BUCKET'] = @orig_bucket_env
    end

    it "returns the entity and storage configuration" do
      allow(CfdpMib).to receive(:bucket).and_return('config')
      get :info
      expect(response).to have_http_status(:success)
      parsed = JSON.parse(response.body)
      expect(parsed["source_entity_id"]).to eq(1)
      expect(parsed["remote_entity_ids"]).to eq([2, 3])
      expect(parsed["root_path"]).to eq('/DEFAULT/targets_modified/CFDP/tmp')
      expect(parsed["bucket"]).to eq('config')
      expect(parsed["bucket_explorer_root"]).to eq('config')
    end

    it "returns no bucket explorer root without a bucket" do
      allow(CfdpMib).to receive(:bucket).and_return(nil)
      get :info
      parsed = JSON.parse(response.body)
      expect(parsed["bucket"]).to be_nil
      expect(parsed["bucket_explorer_root"]).to be_nil
    end

    it "returns no bucket explorer root for a bucket COSMOS does not know" do
      allow(CfdpMib).to receive(:bucket).and_return('my-s3-bucket')
      get :info
      expect(JSON.parse(response.body)["bucket_explorer_root"]).to be_nil
    end
  end

  describe "FILE requests" do
    it "returns the contents of a file in the root path" do
      allow(CfdpMib).to receive(:file_size).with('listing.txt').and_return(24)
      file = StringIO.new('[{"name": "small2.bin"}]')
      expect(CfdpMib).to receive(:get_source_file).with('listing.txt').and_return(file)
      allow(CfdpMib).to receive(:complete_source_file)
      get :file, params: { name: 'listing.txt' }
      expect(response).to have_http_status(:success)
      expect(response.body).to eq('[{"name": "small2.bin"}]')
    end

    it "returns binary contents unchanged" do
      contents = "\x00\x01\xFF\xFE listing".b
      allow(CfdpMib).to receive(:file_size).with('listing.bin').and_return(contents.bytesize)
      allow(CfdpMib).to receive(:get_source_file).with('listing.bin').and_return(StringIO.new(contents))
      allow(CfdpMib).to receive(:complete_source_file)
      get :file, params: { name: 'listing.bin' }
      expect(response).to have_http_status(:success)
      expect(response.media_type).to eq('application/octet-stream')
      expect(response.body.b).to eq(contents)
    end

    it "returns 404 when the file does not exist" do
      # The bucket client returns an empty file for a missing key so check first
      allow(CfdpMib).to receive(:file_size).with('missing.txt').and_return(nil)
      expect(CfdpMib).not_to receive(:get_source_file)
      get :file, params: { name: 'missing.txt' }
      expect(response).to have_http_status(:not_found)
    end

    it "returns 413 with the size when the file is larger than max_bytes" do
      allow(CfdpMib).to receive(:file_size).with('big.bin').and_return(5000000)
      expect(CfdpMib).not_to receive(:get_source_file)
      get :file, params: { name: 'big.bin', max_bytes: '1048576' }
      expect(response).to have_http_status(:payload_too_large)
      expect(JSON.parse(response.body)["size"]).to eq(5000000)
    end

    it "returns a file within max_bytes" do
      allow(CfdpMib).to receive(:file_size).with('small.txt').and_return(3)
      allow(CfdpMib).to receive(:get_source_file).and_return(StringIO.new('abc'))
      allow(CfdpMib).to receive(:complete_source_file)
      get :file, params: { name: 'small.txt', max_bytes: '1048576' }
      expect(response).to have_http_status(:success)
      expect(response.body).to eq('abc')
    end

    it "returns 404 when the file disappears before it is read" do
      allow(CfdpMib).to receive(:file_size).with('gone.txt').and_return(3)
      allow(CfdpMib).to receive(:get_source_file).with('gone.txt').and_return(nil)
      get :file, params: { name: 'gone.txt' }
      expect(response).to have_http_status(:not_found)
    end

    it "returns an empty file with a zero-byte limit" do
      allow(CfdpMib).to receive(:file_size).with('empty.txt').and_return(0)
      allow(CfdpMib).to receive(:get_source_file).with('empty.txt').and_return(StringIO.new(''))
      allow(CfdpMib).to receive(:complete_source_file).and_call_original
      get :file, params: { name: 'empty.txt', max_bytes: '0' }
      expect(response).to have_http_status(:success)
      expect(response.body).to eq('')
    end

    it "bounds the read when the file grows after the size check" do
      allow(CfdpMib).to receive(:file_size).with('growing.txt').and_return(3)
      file = StringIO.new('abcdef')
      allow(CfdpMib).to receive(:get_source_file).with('growing.txt').and_return(file)
      expect(file).to receive(:read).with(4).and_call_original
      expect(CfdpMib).to receive(:complete_source_file).with(file).and_call_original
      get :file, params: { name: 'growing.txt', max_bytes: '3' }
      expect(response).to have_http_status(:payload_too_large)
      expect(JSON.parse(response.body)['size']).to eq(6)
      expect(file).to be_closed
    end

    it "allows a symlink that points inside the root path" do
      Dir.mktmpdir do |dir|
        File.write(File.join(dir, 'real.txt'), 'abc')
        File.symlink(File.join(dir, 'real.txt'), File.join(dir, 'link.txt'))
        allow(CfdpMib).to receive(:root_path).and_return(dir)
        allow(CfdpMib).to receive(:bucket).and_return(nil)
        allow(CfdpMib).to receive(:file_size).with('link.txt').and_return(3)
        allow(CfdpMib).to receive(:get_source_file).with('link.txt').and_return(StringIO.new('abc'))
        allow(CfdpMib).to receive(:complete_source_file)
        get :file, params: { name: 'link.txt' }
        expect(response).to have_http_status(:success)
      end
    end

    it "returns 404 for a missing file when the root path is a symlink" do
      Dir.mktmpdir do |dir|
        root = File.join(dir, 'root')
        Dir.mkdir(root)
        link = File.join(dir, 'link')
        File.symlink(root, link)
        allow(CfdpMib).to receive(:root_path).and_return(link)
        allow(CfdpMib).to receive(:bucket).and_return(nil)
        expect(CfdpMib).to receive(:file_size).with('missing.txt').and_return(nil)
        expect(CfdpMib).not_to receive(:get_source_file)
        get :file, params: { name: 'missing.txt' }
        expect(response).to have_http_status(:not_found)
      end
    end

    it "rejects a non-numeric max_bytes" do
      get :file, params: { name: 'small.txt', max_bytes: 'lots' }
      expect(response).to have_http_status(:bad_request)
    end

    it "interprets leading-zero max_bytes as decimal" do
      allow(CfdpMib).to receive(:file_size).with('small.txt').and_return(9)
      allow(CfdpMib).to receive(:get_source_file).and_return(StringIO.new('123456789'))
      allow(CfdpMib).to receive(:complete_source_file)
      get :file, params: { name: 'small.txt', max_bytes: '010' }
      expect(response).to have_http_status(:success)
      get :file, params: { name: 'small.txt', max_bytes: '008' }
      expect(response).to have_http_status(:payload_too_large)
    end

    it "closes the source file when reading fails" do
      allow(CfdpMib).to receive(:file_size).with('broken.txt').and_return(3)
      file = StringIO.new('abc')
      allow(file).to receive(:read).and_raise(IOError, 'read failed')
      allow(CfdpMib).to receive(:get_source_file).and_return(file)
      expect(CfdpMib).to receive(:complete_source_file).with(file).and_call_original
      get :file, params: { name: 'broken.txt' }
      expect(response).to have_http_status(:internal_server_error)
      expect(file).to be_closed
    end

    it "rejects a local symlink pointing outside the root path" do
      Dir.mktmpdir do |dir|
        root = File.join(dir, 'root')
        Dir.mkdir(root)
        File.write(File.join(dir, 'secret.txt'), 'secret')
        File.symlink(File.join(dir, 'secret.txt'), File.join(root, 'link.txt'))
        allow(CfdpMib).to receive(:root_path).and_return(root)
        allow(CfdpMib).to receive(:bucket).and_return(nil)
        expect(CfdpMib).not_to receive(:get_source_file)
        get :file, params: { name: 'link.txt' }
        expect(response).to have_http_status(:bad_request)
      end
    end

    it "rejects traversal through a symlink followed by a parent directory" do
      Dir.mktmpdir do |dir|
        root = File.join(dir, 'root')
        Dir.mkdir(root)
        outside = File.join(dir, 'outside')
        Dir.mkdir(outside)
        Dir.mkdir(File.join(outside, 'child'))
        File.write(File.join(outside, 'secret.txt'), 'secret')
        File.symlink(File.join(outside, 'child'), File.join(root, 'link'))
        allow(CfdpMib).to receive(:root_path).and_return(root)
        allow(CfdpMib).to receive(:bucket).and_return(nil)
        expect(CfdpMib).not_to receive(:file_size)
        expect(CfdpMib).not_to receive(:get_source_file)
        get :file, params: { name: 'link/../secret.txt' }
        expect(response).to have_http_status(:bad_request)
      end
    end

    it "rejects a path outside the root path" do
      allow(CfdpMib).to receive(:root_path).and_return('/tmp/cfdp')
      expect(CfdpMib).not_to receive(:get_source_file)
      get :file, params: { name: '../../etc/passwd' }
      expect(response).to have_http_status(:bad_request)
    end

    it "requires name" do
      get :file
      expect(response).to have_http_status(:bad_request)
    end
  end

  describe "check_authorization" do
    before(:each) do
      # Reset the mock to allow the real method to be called
      allow(controller).to receive(:check_authorization).and_call_original

      # Setup mocks needed by the method
      @entity = {
        "id" => 1,
        "cmd_info" => ["TARGET", "PACKET", "ITEM"],
        "tlm_info" => []
      }

      allow(CfdpMib).to receive(:entity).and_return(@entity)
      allow(CfdpMib).to receive(:source_entity_id).and_return(1)
      allow(CfdpMib).to receive(:cleanup_old_transactions)
    end

    it "authorizes when entity_id is numeric" do
      allow(controller).to receive(:authorization).and_return(true)

      expect(controller.send(:check_authorization)).to be true
    end
  end

  describe "error handling for suspend/resume/report/directory_listing" do
    it "handles errors from suspend" do
      allow(@mock_user).to receive(:suspend).and_raise("Test error")
      post :suspend, params: { transaction_id: "1__123" }
      expect(response).to have_http_status(:internal_server_error)
      expect(JSON.parse(response.body)["message"]).to include("Test error")
    end

    it "handles errors from resume" do
      allow(@mock_user).to receive(:resume).and_raise("Test error")
      post :resume, params: { transaction_id: "1__123" }
      expect(response).to have_http_status(:internal_server_error)
      expect(JSON.parse(response.body)["message"]).to include("Test error")
    end

    it "handles errors from report" do
      allow(@mock_user).to receive(:report).and_raise("Test error")
      post :report, params: { transaction_id: "1__123" }
      expect(response).to have_http_status(:internal_server_error)
      expect(JSON.parse(response.body)["message"]).to include("Test error")
    end

    it "handles errors from directory_listing" do
      allow(@mock_user).to receive(:start_directory_listing).and_raise("Test error")
      post :directory_listing, params: { remote_entity_id: "2", directory_name: "d", directory_file_name: "f.txt" }
      expect(response).to have_http_status(:internal_server_error)
      expect(JSON.parse(response.body)["message"]).to include("Test error")
    end
  end

  # Exercise the real check_authorization through the directory_listing action
  # (which uses remote_entity_id) to cover its validation/error branches.
  describe "check_authorization branches" do
    before(:each) do
      allow(controller).to receive(:check_authorization).and_call_original
      allow(controller).to receive(:authorization).and_return(true)
    end

    it "rejects a non-numeric remote_entity_id" do
      post :directory_listing, params: { remote_entity_id: "abc", directory_name: "d", directory_file_name: "f.txt" }
      expect(response).to have_http_status(:bad_request)
      expect(JSON.parse(response.body)["message"]).to include("remote_entity_id must be numeric")
    end

    it "authorizes a numeric remote_entity_id with configured cmd_info" do
      allow(CfdpMib).to receive(:entity).with(2).and_return({ "cmd_info" => %w[TGT PKT ITEM] })
      expect(@mock_user).to receive(:start_directory_listing).and_return(@mock_transaction)
      post :directory_listing, params: { remote_entity_id: "2", directory_name: "d", directory_file_name: "f.txt" }
      expect(response).to have_http_status(:success)
    end

    it "falls back to tlm_info when cmd_info is not configured" do
      allow(CfdpMib).to receive(:entity).with(2).and_return({ "cmd_info" => [], "tlm_info" => [%w[TGT PKT ITEM]] })
      expect(@mock_user).to receive(:start_directory_listing).and_return(@mock_transaction)
      post :directory_listing, params: { remote_entity_id: "2", directory_name: "d", directory_file_name: "f.txt" }
      expect(response).to have_http_status(:success)
    end

    it "rejects when neither cmd_info nor tlm_info is configured" do
      allow(CfdpMib).to receive(:entity).with(2).and_return({ "cmd_info" => [], "tlm_info" => [] })
      post :directory_listing, params: { remote_entity_id: "2", directory_name: "d", directory_file_name: "f.txt" }
      expect(response).to have_http_status(:bad_request)
      expect(JSON.parse(response.body)["message"]).to include("info not configured")
    end

    it "rejects an unknown entity" do
      allow(CfdpMib).to receive(:entity).with(2).and_return(nil)
      post :directory_listing, params: { remote_entity_id: "2", directory_name: "d", directory_file_name: "f.txt" }
      expect(response).to have_http_status(:bad_request)
      expect(JSON.parse(response.body)["message"]).to include("Unknown entity")
    end
  end

  # file and info read local storage and configuration, so permission on a remote or
  # destination entity's target must not grant access when the source entity's is denied.
  describe "file and info authorization" do
    before(:each) do
      allow(controller).to receive(:check_authorization).and_call_original
      allow(controller).to receive(:authorization).and_call_original
      allow(CfdpMib).to receive(:source_entity_id).and_return(1)
      allow(CfdpMib).to receive(:entity).with(1).and_return({ "cmd_info" => %w[SRC PKT ITEM] })
      allow(CfdpMib).to receive(:entity).with(2).and_return({ "cmd_info" => %w[REMOTE PKT ITEM] })
      allow(CfdpMib).to receive(:entities).and_return({ 1 => {}, 2 => {} })
      allow(CfdpMib).to receive(:root_path).and_return('/tmp')
      allow(CfdpMib).to receive(:bucket).and_return('config')
      allow(CfdpMib).to receive(:file_size).with('listing.txt').and_return(2)
      allow(CfdpMib).to receive(:get_source_file).with('listing.txt') { StringIO.new('[]') }
      allow(CfdpMib).to receive(:complete_source_file)
    end

    def allow_targets(*allowed)
      allow(controller).to receive(:authorize) do |permission:, target_name:, **|
        raise OpenC3::ForbiddenError, "#{permission} #{target_name}" unless allowed.include?(target_name)
      end
    end

    [:remote_entity_id, :destination_entity_id].each do |selector|
      it "denies file when only the #{selector} entity is permitted" do
        allow_targets('REMOTE')
        get :file, params: { name: 'listing.txt', selector => '2' }
        expect(response).to have_http_status(:forbidden)
        expect(CfdpMib).not_to have_received(:get_source_file)
      end

      it "denies info when only the #{selector} entity is permitted" do
        allow_targets('REMOTE')
        get :info, params: { selector => '2' }
        expect(response).to have_http_status(:forbidden)
      end

      it "allows file and info with source entity permission whatever #{selector} is" do
        allow_targets('SRC')
        get :file, params: { name: 'listing.txt', selector => '2' }
        expect(response).to have_http_status(:success)
        expect(response.body).to eq('[]')
        get :info, params: { selector => '2' }
        expect(response).to have_http_status(:success)
      end
    end

    it "still authorizes remote entity commands against the remote entity" do
      allow_targets('REMOTE')
      expect(@mock_user).to receive(:start_directory_listing).and_return(@mock_transaction)
      post :directory_listing, params: { remote_entity_id: "2", directory_name: "d", directory_file_name: "f.txt" }
      expect(response).to have_http_status(:success)
    end
  end
end
