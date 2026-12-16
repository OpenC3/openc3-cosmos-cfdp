# encoding: ascii-8bit

# Copyright 2023 OpenC3, Inc.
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
# The development of this software was funded in-whole or in-part by MethaneSAT LLC.

# Table 8-2: Remote Entity Configuration Information
# Remote entity ID
# Protocol version number
# UT address
# Positive ACK timer interval
# NAK timer interval
# Keep Alive interval
# Immediate NAK mode enabled
# Default transmission mode
# Transaction closure requested
# Check limit
# Default type of checksum to calculate for all file transmission to this remote entity
# Disposition of incomplete received file on transaction cancellation
# CRCs required on transmission
# Maximum file segment length
# Keep Alive discrepancy limit
# Positive ACK timer expiration limit
# NAK timer expiration limit
# Transaction inactivity limit
# Start of transmission opportunity
# End of transmission opportunity
# Start of reception opportunity
# End of reception opportunity

require 'openc3/models/microservice_model'
require 'openc3/utilities/bucket'
require 'openc3/utilities/logger'
require 'openc3/config/config_parser'
require_relative 'cfdp_transaction'
require_relative 'cfdp_source_transaction'
require_relative 'cfdp_receive_transaction'
require 'tempfile'
require 'fileutils'
require 'json'
begin
  require 'json/add/string'
rescue LoadError
  # Earlier json didn't have this file
end

class Tempfile
  def persist(filename)
    FileUtils.mv(self.path, filename)
    ObjectSpace.undefine_finalizer(self)
  end
end

class CfdpMib

  KNOWN_FAULT_TYPES = [
    "ACK_LIMIT_REACHED",
    "KEEP_ALIVE_LIMIT_REACHED",
    "INVALID_TRANSMISSION_MODE",
    "FILESTORE_REJECTION",
    "FILE_CHECKSUM_FAILURE",
    "FILE_SIZE_ERROR",
    "NAK_LIMIT_REACHED",
    "INACTIVITY_DETECTED",
    "INVALID_FILE_STRUCTURE",
    "CHECK_LIMIT_REACHED",
    "UNSUPPORTED_CHECKSUM_TYPE",
  ]

  KNOWN_FAULT_RESPONSES = [
    "ISSUE_NOTICE_OF_CANCELLATION",
    "ISSUE_NOTICE_OF_SUSPENSION",
    "IGNORE_ERROR",
    "ABANDON_TRANSACTION",
  ]

  KNOWN_FIELD_NAMES = [
    'protocol_version_number',
    'cmd_info',
    'ack_timer_interval',
    'nak_timer_interval',
    'keep_alive_interval',
    'check_interval',
    'immediate_nak_mode',
    'default_transmission_mode',
    'transaction_closure_requested',
    'check_limit',
    'default_checksum_type',
    'incomplete_file_disposition',
    'crcs_required',
    'maximum_file_segment_length',
    'keep_alive_discrepancy_limit',
    'ack_timer_expiration_limit',
    'nak_timer_expiration_limit',
    'transaction_inactivity_limit',
    'entity_id_length',
    'sequence_number_length',
    'enable_acks',
    'enable_keep_alive',
    'enable_finished',
    'enable_eof_nak',
    'cmd_delay',
    'tlm_info',
    'eof_sent_indication',
    'eof_recv_indication',
    'file_segment_recv_indication',
    'transaction_finished_indication',
    'suspended_indication',
    'resume_indication',
    'fault_handler',
    'transaction_retain_seconds'
  ]

  @@source_entity_id = 0
  @@entities = {}
  @@bucket = nil
  @@root_path = "/"
  @@prevent_received_file_overwrite = true
  @@allow_duplicate_transaction_ids = false
  @@transaction_cleanup_frequency_hours = 24
  @@transactions = {}

  def self.transactions
    @@transactions
  end

  def self.entity(entity_id)
    return @@entities[entity_id]
  end

  def self.entities
    return @@entities
  end

  def self.source_entity_id=(id)
    @@source_entity_id = id
  end

  def self.source_entity_id
    @@source_entity_id
  end

  def self.source_entity
    return @@entities[@@source_entity_id]
  end

  def self.bucket=(bucket)
    @@bucket = bucket
  end

  def self.bucket
    return @@bucket
  end

  def self.root_path=(root_path)
    # Always store an absolute path so filestore path safety checks work.
    # A leading '/' is stripped from bucket keys (see bucket_key).
    root_path = root_path.to_s
    root_path = "/#{root_path}" unless root_path.start_with?('/')
    @@root_path = root_path
  end

  def self.root_path
    @@root_path
  end

  def self.prevent_received_file_overwrite=(prevent_received_file_overwrite)
    @@prevent_received_file_overwrite = prevent_received_file_overwrite
  end

  def self.prevent_received_file_overwrite
    @@prevent_received_file_overwrite
  end

  def self.allow_duplicate_transaction_ids=(allow_duplicate_transaction_ids)
    @@allow_duplicate_transaction_ids = allow_duplicate_transaction_ids
  end

  def self.allow_duplicate_transaction_ids
    @@allow_duplicate_transaction_ids
  end

  def self.transaction_cleanup_frequency_hours=(transaction_cleanup_frequency_hours)
    @@transaction_cleanup_frequency_hours = transaction_cleanup_frequency_hours
  end

  def self.transaction_cleanup_frequency_hours
    @@transaction_cleanup_frequency_hours
  end

  def self.define_entity(entity_id)
    entity_id = Integer(entity_id)
    entity = {}
    entity['id'] = entity_id

    # Remote Entity Settings
    # Blue Book Version 5 upped this number to 1
    entity['protocol_version_number'] = 1
    entity['cmd_info'] = nil
    entity['ack_timer_interval'] = 600
    entity['nak_timer_interval'] = 600
    entity['keep_alive_interval'] = 600
    entity['check_interval'] = 600
    entity['immediate_nak_mode'] = true
    entity['default_transmission_mode'] = 'UNACKNOWLEDGED'
    entity['transaction_closure_requested'] = "CLOSURE_REQUESTED"
    entity['default_checksum_type'] = 0
    entity['incomplete_file_disposition'] = "DISCARD"
    entity['crcs_required'] = true
    entity['maximum_file_segment_length'] = 1024
    entity['keep_alive_discrepancy_limit'] = entity['maximum_file_segment_length'] * 1000
    entity['ack_timer_expiration_limit'] = 1
    entity['nak_timer_expiration_limit'] = 1
    entity['transaction_inactivity_limit'] = 1
    entity['check_limit'] = 1
    entity['entity_id_length'] = 0 # 0 = 1 byte
    entity['sequence_number_length'] = 0 # 0 = 1 byte
    entity['enable_acks'] = true
    entity['enable_keep_alive'] = true
    entity['enable_finished'] = true
    entity['enable_eof_nak'] = false
    entity['cmd_delay'] = nil

    # Local Entity Settings
    entity['tlm_info'] = []
    entity['eof_sent_indication'] = true
    entity['eof_recv_indication'] = true
    entity['file_segment_recv_indication'] = true
    entity['transaction_finished_indication'] = true
    entity['suspended_indication'] = true
    entity['resume_indication'] = true
    entity['fault_handler'] = {}
    entity['fault_handler']["ACK_LIMIT_REACHED"] = "IGNORE_ERROR"
    entity['fault_handler']["KEEP_ALIVE_LIMIT_REACHED"] = "IGNORE_ERROR"
    entity['fault_handler']["INVALID_TRANSMISSION_MODE"] = "IGNORE_ERROR"
    entity['fault_handler']["FILESTORE_REJECTION"] = "IGNORE_ERROR"
    entity['fault_handler']["FILE_CHECKSUM_FAILURE"] = "IGNORE_ERROR"
    entity['fault_handler']["FILE_SIZE_ERROR"] = "IGNORE_ERROR"
    entity['fault_handler']["NAK_LIMIT_REACHED"] = "IGNORE_ERROR"
    entity['fault_handler']["INACTIVITY_DETECTED"] = "ISSUE_NOTICE_OF_CANCELLATION"
    entity['fault_handler']["INVALID_FILE_STRUCTURE"] = "IGNORE_ERROR"
    entity['fault_handler']["CHECK_LIMIT_REACHED"] = "IGNORE_ERROR"
    entity['fault_handler']["UNSUPPORTED_CHECKSUM_TYPE"] = "IGNORE_ERROR"
    entity['transaction_retain_seconds'] = 86400.0

    # TODO: Use interface connected? to limit opportunities?
    @@entities[entity_id] = entity
    return entity
  end

  def self.set_entity_value(entity_id, field_name, value)
    field_name = field_name.downcase
    entity_id = Integer(entity_id)
    raise "Unknown OPTION #{field_name}" unless KNOWN_FIELD_NAMES.include?(field_name)
    case field_name
    when 'tlm_info'
      if value.length == 3
        @@entities[entity_id][field_name] << value
      else
        raise "Invalid tlm_info: #{value}"
      end
    when 'cmd_info'
      if value.length == 3
        @@entities[entity_id][field_name] = value
      else
        raise "Invalid cmd_info: #{value}"
      end
    else
      @@entities[entity_id][field_name] = value
    end
  end

  # S3 treats '/' as an ordinary key character so a leading '/' would put every
  # object under a hidden top level folder named '/'. root_path stays absolute
  # for filesystem use and path safety checks, so strip it only for bucket keys.
  def self.bucket_key(path)
    path.sub(/\A\/+/, '')
  end

  def self.get_source_file(source_file_name)
    return nil if source_file_name.nil?
    file_name = File.join(@@root_path, source_file_name)
    if self.bucket
      file = Tempfile.new('cfdp', binmode: true)
      # The bucket client returns nil rather than raising for a key that doesn't exist
      unless OpenC3::Bucket.getClient().get_object(bucket: self.bucket, key: bucket_key(file_name), path: file.path)
        file.close!
        OpenC3::Logger.error("Source file #{file_name} not found in bucket #{self.bucket}", scope: ENV['OPENC3_SCOPE'])
        return nil
      end
    else
      file = File.open(file_name, 'rb')
    end
    file
  rescue Errno::ENOENT => error
    OpenC3::Logger.error(error.message, scope: ENV['OPENC3_SCOPE'])
    nil
  end

  # Size in bytes of a file relative to the root path, or nil if it doesn't exist
  def self.file_size(file_name)
    file_path = File.join(@@root_path, file_name.to_s)
    if self.bucket
      OpenC3::Bucket.getClient().head_object(bucket: self.bucket, key: bucket_key(file_path)).content_length
    else
      File.file?(file_path) ? File.size(file_path) : nil
    end
  # Errno::ENOENT: the local file was deleted between File.file? and File.size
  rescue OpenC3::Bucket::NotFound, Errno::ENOENT
    nil
  end

  def self.list_directory_files(directory_name)
    return if directory_name.nil?
    directory_path = File.join(@@root_path, directory_name)
    if self.bucket
      client = OpenC3::Bucket.getClient()
      prefix = bucket_key(directory_path) # list_objects doesn't work if you prepend a /
      prefix += '/' unless prefix.end_with?('/') # but it needs a trailing / otherwise you could conflict with other dirs
      objects = client.list_objects(bucket: self.bucket, prefix: prefix)
      objects.each do |object|
        next if object[:key].end_with?('/')
        filename = object[:key].sub(/^#{Regexp.escape(bucket_key(@@root_path))}/, '')
        yield filename
      end
    else
      return unless Dir.exist?(directory_path)
      Dir.entries(directory_path).each do |entry|
        next if entry == '.' || entry == '..'
        file_path = File.join(directory_path, entry) # path
        next unless File.file?(file_path)
        filename = File.join(directory_name, entry) # name
        yield filename
      end
    end
  rescue StandardError => error
    OpenC3::Logger.error(error.message, scope: ENV['OPENC3_SCOPE'])
  end

  def self.complete_source_file(file)
    file.close if file
  end

  def self.put_destination_file(destination_filename, tmp_file, timestamp_format = "_%Y%m%d_%H%M%S")
    file_name = File.join(@@root_path, destination_filename)
    actual_filename = destination_filename

    if self.bucket
      client = OpenC3::Bucket.getClient()
      if @@prevent_received_file_overwrite && client.check_object(bucket: self.bucket, key: bucket_key(file_name))
        # File exists, append timestamp to not overwrite it
        timestamp = Time.now.utc.strftime(timestamp_format)
        file_extension = File.extname(destination_filename)
        base_name = File.basename(destination_filename, file_extension)
        actual_filename = "#{base_name}#{timestamp}#{file_extension}"
        # Keep the file in the requested directory
        directory = File.dirname(destination_filename)
        actual_filename = File.join(directory, actual_filename) unless directory == '.'
        file_name = File.join(@@root_path, actual_filename)
      end
      client.put_object(bucket: self.bucket, key: bucket_key(file_name), body: tmp_file.open.read)
    else
      if @@prevent_received_file_overwrite && File.exist?(file_name)
        # File exists, append timestamp to not overwrite it
        timestamp = Time.now.utc.strftime(timestamp_format)
        file_extension = File.extname(destination_filename)
        base_name = File.basename(destination_filename, file_extension)
        actual_filename = "#{base_name}#{timestamp}#{file_extension}"
        # Keep the file in the requested directory
        directory = File.dirname(destination_filename)
        actual_filename = File.join(directory, actual_filename) unless directory == '.'
        file_name = File.join(@@root_path, actual_filename)
      end
      tmp_file.persist(file_name)
    end
    tmp_file.unlink
    return true, actual_filename
  rescue => error
    OpenC3::Logger.error(error.message, scope: ENV['OPENC3_SCOPE'])
    # Something went wrong so return false
    return false, nil
  end

  # Whether an absolute path is the root path or inside it. A plain prefix
  # check would also accept a sibling such as /data/cfdp-private for /data/cfdp.
  def self.path_within_root?(path)
    root_path = File.absolute_path(@@root_path)
    path == root_path or path.start_with?(File.join(root_path, ''))
  end

  def self.filestore_request(action_code, first_file_name, second_file_name)
    # Apply root path
    first_file_name = File.join(@@root_path, first_file_name.to_s)
    second_file_name = File.join(@@root_path, second_file_name.to_s) if second_file_name

    # Handle file path safety
    first_file_name = File.absolute_path(first_file_name)
    second_file_name = File.absolute_path(second_file_name) if second_file_name
    if !path_within_root?(first_file_name) or (second_file_name and !path_within_root?(second_file_name))
      return "NOT_ALLOWED", "Dangerous filename"
    end

    status_code = nil
    filestore_message = nil
    begin
      case action_code
      when "CREATE_FILE"
        if self.bucket
          OpenC3::Bucket.getClient().put_object(bucket: self.bucket, key: bucket_key(first_file_name), body: '')
        else
          FileUtils.touch(first_file_name)
        end
        status_code = "SUCCESSFUL"

      when "DELETE_FILE"
        if self.bucket
          client = OpenC3::Bucket.getClient()
          if client.check_object(bucket: self.bucket, key: bucket_key(first_file_name))
            client.delete_object(bucket: self.bucket, key: bucket_key(first_file_name))
            status_code = "SUCCESSFUL"
          else
            status_code = "FILE_DOES_NOT_EXIST"
          end
        else
          if File.exist?(first_file_name)
            FileUtils.rm(first_file_name)
            status_code = "SUCCESSFUL"
          else
            status_code = "FILE_DOES_NOT_EXIST"
          end
        end

      when "RENAME_FILE"
        if self.bucket
          client = OpenC3::Bucket.getClient()
          if client.check_object(bucket: self.bucket, key: bucket_key(second_file_name))
            status_code = "NEW_FILE_ALREADY_EXISTS"
          elsif not client.check_object(bucket: self.bucket, key: bucket_key(first_file_name))
            status_code = "OLD_FILE_DOES_NOT_EXIST"
          else
            temp = Tempfile.new('cfdp', binmode: true)
            client.get_object(bucket: self.bucket, key: bucket_key(first_file_name), path: temp.path)
            client.put_object(bucket: self.bucket, key: bucket_key(second_file_name), body: temp.read)
            client.delete_object(bucket: self.bucket, key: bucket_key(first_file_name))
            temp.unlink
            status_code = "SUCCESSFUL"
          end
        else
          if File.exist?(second_file_name)
            status_code = "NEW_FILE_ALREADY_EXISTS"
          elsif not File.exist?(first_file_name)
            status_code = "OLD_FILE_DOES_NOT_EXIST"
          else
            FileUtils.mv(first_file_name, second_file_name)
            status_code = "SUCCESSFUL"
          end
        end

      when "APPEND_FILE"
        if self.bucket
          client = OpenC3::Bucket.getClient()
          if not client.check_object(bucket: self.bucket, key: bucket_key(first_file_name))
            status_code = "FILE_1_DOES_NOT_EXIST"
          elsif not client.check_object(bucket: self.bucket, key: bucket_key(second_file_name))
            status_code = "FILE_2_DOES_NOT_EXIST"
          else
            temp1 = Tempfile.new('cfdp', binmode: true)
            temp2 = Tempfile.new('cfdp', binmode: true)
            client.get_object(bucket: self.bucket, key: bucket_key(first_file_name), path: temp1.path)
            client.get_object(bucket: self.bucket, key: bucket_key(second_file_name), path: temp2.path)
            client.put_object(bucket: self.bucket, key: bucket_key(first_file_name), body: temp1.read + temp2.read)
            temp1.unlink
            temp2.unlink
            status_code = "SUCCESSFUL"
          end
        else
          if not File.exist?(first_file_name)
            status_code = "FILE_1_DOES_NOT_EXIST"
          elsif not File.exist?(second_file_name)
            status_code = "FILE_2_DOES_NOT_EXIST"
          else
            File.open(first_file_name, 'ab') do |file|
              file.write(File.read(second_file_name))
            end
            status_code = "SUCCESSFUL"
          end
        end

      when "REPLACE_FILE"
        if self.bucket
          client = OpenC3::Bucket.getClient()
          if not client.check_object(bucket: self.bucket, key: bucket_key(first_file_name))
            status_code = "FILE_1_DOES_NOT_EXIST"
          elsif not client.check_object(bucket: self.bucket, key: bucket_key(second_file_name))
            status_code = "FILE_2_DOES_NOT_EXIST"
          else
            temp = Tempfile.new('cfdp', binmode: true)
            client.get_object(bucket: self.bucket, key: bucket_key(second_file_name), path: temp.path)
            client.put_object(bucket: self.bucket, key: bucket_key(first_file_name), body: temp.read)
            temp.unlink
            status_code = "SUCCESSFUL"
          end
        else
          if not File.exist?(first_file_name)
            status_code = "FILE_1_DOES_NOT_EXIST"
          elsif not File.exist?(second_file_name)
            status_code = "FILE_2_DOES_NOT_EXIST"
          else
            File.open(first_file_name, 'wb') do |file|
              file.write(File.read(second_file_name))
            end
            status_code = "SUCCESSFUL"
          end
        end

      when "CREATE_DIRECTORY"
        # Creating a directory in a bucket doesn't make sense so it's a noop
        FileUtils.mkdir(first_file_name) unless self.bucket
        status_code = "SUCCESSFUL"

      when "REMOVE_DIRECTORY"
        if self.bucket
          # Stand alone directories don't make sense in buckets because
          # it's only files which are stored and the path is a string.
          # Thus we'll just always return SUCCESSFUL.
          status_code = "SUCCESSFUL"
        else
          if not Dir.exist?(first_file_name)
            status_code = "DOES_NOT_EXIST"
          else
            FileUtils.rmdir(first_file_name)
            status_code = "SUCCESSFUL"
          end
        end

      when "DENY_FILE"
        if self.bucket
          begin
            OpenC3::Bucket.getClient().delete_object(bucket: self.bucket, key: bucket_key(first_file_name))
          rescue
            # Don't care if the file doesn't exist
          end
          status_code = "SUCCESSFUL"
        else
          if File.exist?(first_file_name)
            FileUtils.rm(first_file_name)
            status_code = "SUCCESSFUL"
          else
            status_code = "SUCCESSFUL"
          end
        end

      when "DENY_DIRECTORY"
        if self.bucket
          # Stand alone directories don't make sense in buckets because
          # it's only files which are stored and the path is a string.
          # Thus we'll just always return SUCCESSFUL.
          status_code = "SUCCESSFUL"
        else
          if not Dir.exist?(first_file_name)
            status_code = "SUCCESSFUL"
          else
            FileUtils.rmdir(first_file_name)
            status_code = "SUCCESSFUL"
          end
        end

      else
        status_code = "NOT_PERFORMED"
        filestore_message = "Unknown action code: #{action_code}"
      end
    rescue => err
      if action_code != "CREATE_DIRECTORY"
        status_code = "NOT_ALLOWED"
      else
        status_code = "CANNOT_BE_CREATED"
      end
      filestore_message = "#{err.class}:#{err.message}"
    end

    return status_code, filestore_message
  end

  def self.setup
    # Get options for our microservice
    model = OpenC3::MicroserviceModel.get_model(name: ENV['OPENC3_MICROSERVICE_NAME'], scope: ENV['OPENC3_SCOPE'])

    # Initialize MIB from OPTIONS
    current_entity_id = nil
    source_entity_defined = false
    destination_entity_defined = false
    root_path_defined = false
    model.options.each do |option|
      field_name = option[0].to_s.downcase
      value = option[1..-1]
      value = value[0] if value.length == 1
      case field_name
      when 'source_entity_id'
        source_entity_defined = true
        current_entity_id = Integer(value)
        CfdpMib.define_entity(current_entity_id)
        CfdpMib.source_entity_id = current_entity_id
      when 'destination_entity_id'
        destination_entity_defined = true
        current_entity_id = Integer(value)
        CfdpMib.define_entity(current_entity_id)
      when 'bucket'
        CfdpMib.bucket = value
      when 'root_path'
        root_path_defined = true
        CfdpMib.root_path = value
      when 'prevent_received_file_overwrite'
        CfdpMib.prevent_received_file_overwrite = value.downcase != "false"
      when 'allow_duplicate_transaction_ids'
        CfdpMib.allow_duplicate_transaction_ids = value.downcase != "false"
      when 'transaction_cleanup_frequency_hours'
        CfdpMib.transaction_cleanup_frequency_hours = Integer(value)
      else
        if current_entity_id
          case field_name
          when 'protocol_version_number', 'ack_timer_interval', 'nak_timer_interval', 'keep_alive_interval', 'check_interval', 'maximum_file_segment_length',
            'ack_timer_expiration_limit', 'nak_timer_expiration_limit', 'transaction_inactivity_limit', 'check_limit', 'keep_alive_discrepancy_limit'
            CfdpMib.set_entity_value(current_entity_id, field_name, Integer(value))
          when 'cmd_info', 'tlm_info'
            if value.length == 3
              CfdpMib.set_entity_value(current_entity_id, field_name, value)
            else
              raise "Value for MIB setting #{field_name} must be a three part array of target_name, packet_name, item_name"
            end
          when 'cmd_delay', 'transaction_retain_seconds'
            value = Float(value)
            if value >= 0
              CfdpMib.set_entity_value(current_entity_id, field_name, value)
            else
              raise "Value for MIB setting #{field_name} must be greater than or equal to zero"
            end
          when 'immediate_nak_mode', 'crcs_required', 'eof_sent_indication', 'eof_recv_indication', 'file_segment_recv_indication', 'transaction_finished_indication', 'suspended_indication', 'resume_indication',
            'enable_acks', 'enable_keep_alive', 'enable_finished', 'enable_eof_nak'
            value = OpenC3::ConfigParser.handle_true_false(value)
            if value == true or value == false
              CfdpMib.set_entity_value(current_entity_id, field_name, value)
            else
              raise "Value for MIB setting #{field_name} must be true or false"
            end
          when 'default_transmission_mode'
            value = value.to_s.upcase
            if ['ACKNOWLEDGED', 'UNACKNOWLEDGED'].include?(value)
              CfdpMib.set_entity_value(current_entity_id, field_name, value)
            else
              raise "Value for MIB setting #{field_name} must be ACKNOWLEDGED or UNACKNOWLEDGED"
            end
          when 'entity_id_length', 'sequence_number_length'
            value = Integer(value)
            if value >= 0 and value <= 7
              CfdpMib.set_entity_value(current_entity_id, field_name, value)
            else
              raise "Value for MIB setting #{field_name} must be between 0 and 7"
            end
          when 'default_checksum_type'
            value = Integer(value)
            if value >= 0 and value <= 15
              CfdpMib.set_entity_value(current_entity_id, field_name, value)
            else
              raise "Value for MIB setting #{field_name} must be between 0 and 15"
            end
          when 'transaction_closure_requested'
            value = value.to_s.upcase
            if ['CLOSURE_REQUESTED', 'CLOSURE_NOT_REQUESTED'].include?(value)
              CfdpMib.set_entity_value(current_entity_id, field_name, value)
            else
              raise "Value for MIB setting #{field_name} must be CLOSURE_REQUESTED or CLOSURE_NOT_REQUESTED"
            end
          when 'incomplete_file_disposition'
            value = value.to_s.upcase
            if ['DISCARD', 'RETAIN'].include?(value)
              CfdpMib.set_entity_value(current_entity_id, field_name, value)
            else
              raise "Value for MIB setting #{field_name} must be DISCARD or RETAIN"
            end
          when 'fault_handler'
            fault_type = value[0].to_s.upcase
            fault_response = value[1].to_s.upcase

            raise "Value for MIB setting #{field_name} fault_type must be #{KNOWN_FAULT_TYPES.join(", ")}" unless KNOWN_FAULT_TYPES.include?(fault_type)
            raise "Value for MIB setting #{field_name} fault_response must be #{KNOWN_FAULT_RESPONSES.join(", ")}" unless KNOWN_FAULT_RESPONSES.include?(fault_response)
            entity = CfdpMib.entity(current_entity_id)
            entity['fault_handler'][fault_type] = fault_response

          else
            raise "Unknown MIB setting #{field_name}"
          end
        else
          raise "Must declare source_entity_id or destination_entity_id before other options"
        end
      end
    end

    raise "OPTION source_entity_id is required" unless source_entity_defined
    raise "OPTION destination_entity_id is required" unless destination_entity_defined
    raise "OPTION root_path is required" unless root_path_defined

    load_saved_transactions
  end

  def self.load_saved_transactions
    saved_transaction_ids = CfdpTransaction.get_saved_transaction_ids
    loaded_count = 0

    saved_transaction_ids.each do |transaction_id|
      begin
        source_entity_id, transaction_seq_num = transaction_id.split('__').map(&:to_i)
        if source_entity_id == @@source_entity_id
          # This is a source transaction (we initiated it)
          transaction = CfdpSourceTransaction.new(source_entity: @@entities[source_entity_id], transaction_seq_num: transaction_seq_num)
        else
          # This is a receive transaction (initiated by remote entity)
          # We need to create a dummy PDU hash for initialization
          dummy_pdu = {
            "DIRECTIVE_CODE" => "METADATA",
            "SOURCE_ENTITY_ID" => source_entity_id,
            "SEQUENCE_NUMBER" => transaction_seq_num,
            "TRANSMISSION_MODE" => "UNACKNOWLEDGED" # Default, will be overridden by loaded state
          }
          transaction = CfdpReceiveTransaction.new(dummy_pdu, no_persist: true) # Also calls handle_pdu inside
        end

        if transaction.load_state(transaction_id)
          loaded_count += 1
        else
          OpenC3::Logger.warn("CFDP failed to load saved transaction: #{transaction_id}", scope: ENV['OPENC3_SCOPE'])
        end

      rescue => error
        OpenC3::Logger.error("CFDP error loading saved transaction #{transaction_id}: #{error.message}", scope: ENV['OPENC3_SCOPE'])
        # Remove invalid saved state
        OpenC3::Store.del("#{CfdpTransaction.redis_key_prefix}cfdp_transaction_state:#{transaction_id}")
        OpenC3::Store.srem("#{CfdpTransaction.redis_key_prefix}cfdp_saved_transaction_ids", transaction_id)
      end
    end
    OpenC3::Logger.info("CFDP loaded #{loaded_count} saved transactions", scope: ENV['OPENC3_SCOPE'])
  end

  def self.directory_listing(directory_name, directory_file_name)
    # Apply root path
    directory_name = File.join(@@root_path, directory_name.to_s)
    directory_file_name = File.join(@@root_path, directory_file_name.to_s)

    # Handle file path safety
    directory_name = File.absolute_path(directory_name)
    directory_file_name = File.absolute_path(directory_file_name)
    if !path_within_root?(directory_name) or !path_within_root?(directory_file_name)
      return nil
    end

    result = []
    if self.bucket
      dirs, files = OpenC3::Bucket.getClient().list_files(bucket: self.bucket, path: bucket_key(directory_name))
      dirs.each do |dir|
        result << {"directory" => dir}
      end
      files.each do |file|
        result << file
      end
    else
      entries = Dir.entries(directory_name)
      entries.each do |entry|
        next if entry == '.' or entry == '..'
        full_name = File.join(directory_name, entry)
        if File.directory?(full_name)
          result << {"directory" => entry}
        else
          stat = File.stat(full_name)
          result << {"name" => entry, "modified" => stat.mtime.to_s, "size" => stat.size}
        end
      end
    end
    json_result = JSON.pretty_generate(result.as_json)
    return json_result
  end

  def self.clear
    @@source_entity_id = 0
    @@entities = {}
    @@bucket = nil
    @@root_path = "/"
    @@prevent_received_file_overwrite = true
    @@allow_duplicate_transaction_ids = false
    @@transaction_cleanup_frequency_hours = 24
    @@transactions = {}
    CfdpTransaction.clear_saved_transaction_ids
  end

  def self.cleanup_old_transactions(skip_ids: [])
    current_time = Time.now.utc
    transaction_retain_seconds = @@entities[@@source_entity_id]['transaction_retain_seconds']
    cleaned_up_count = 0
    # Iterate a copy because Rails request threads may add transactions concurrently
    @@transactions.to_a.each do |id, transaction|
      next if skip_ids.include?(id)
      if transaction.complete_time and (current_time - transaction.complete_time) > transaction_retain_seconds and transaction.cleanup_ready?
        transaction.delete
        cleaned_up_count += 1
      end
    end
    OpenC3::Logger.info("CFDP cleaned up #{cleaned_up_count} completed transactions", scope: ENV['OPENC3_SCOPE'])
  end
end
