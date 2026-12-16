# encoding: ascii-8bit

# Copyright 2026 OpenC3, Inc.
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

require 'openc3/config/config_parser'

class CfdpController < ApplicationController
  # Put.request (destination CFDP entity ID,
  #   [source file name],
  #   [destination file name],
  #   [segmentation control], # Not supported
  #   [fault handler overrides],
  #   [flow label], # Not supported
  #   [transmission mode],
  #   [closure requested],
  #   [messages to user],
  #   [filestore requests])
  def put
    params.require([:destination_entity_id])
    return unless check_authorization()
    transaction = $cfdp_user.start_source_transaction(params)
    render json: transaction.id
  rescue ActionController::ParameterMissing => error
    render :json => { :status => 'error', :message => error.message }.as_json(), :status => 400
  rescue => error
    render :json => { :status => 'error', :message => "#{error.message}\n#{error.backtrace.join("\n")}" }.as_json(), :status => 500
  end

  def put_dir
    # params matches that of put() except there's "source_directory_name" instead of "source_file_name", and there's no "destination_file_name"
    params.require([:destination_entity_id, :source_directory_name])
    return unless check_authorization()
    transaction_ids = []
    CfdpMib.list_directory_files(params[:source_directory_name]) do |filename|
      file_params = params.dup
      file_params.delete(:source_directory_name)
      file_params[:source_file_name] = filename
      file_params[:destination_file_name] = filename
      transaction = $cfdp_user.start_source_transaction(file_params)
      transaction_ids << transaction.id
    end
    render json: transaction_ids
  rescue ActionController::ParameterMissing => error
    render :json => { :status => 'error', :message => error.message }.as_json(), :status => 400
  rescue => error
    render :json => { :status => 'error', :message => "#{error.message}\n#{error.backtrace.join("\n")}" }.as_json(), :status => 500
  end

  # Cancel.request (transaction ID)
  def cancel
    params.require([:transaction_id])
    return unless check_authorization()
    transaction = $cfdp_user.cancel(params)
    if transaction
      if transaction.state == "CANCELED"
        render json: transaction.id
      else
        render json: nil
      end
    else
      render :json => { :status => 'error', :message => "Transaction #{params[:transaction_id]} not found" }.as_json(), :status => 404
    end
  rescue ActionController::ParameterMissing => error
    render :json => { :status => 'error', :message => error.message }.as_json(), :status => 400
  rescue => error
    render :json => { :status => 'error', :message => "#{error.message}\n#{error.backtrace.join("\n")}" }.as_json(), :status => 500
  end

  # Suspend.request (transaction ID)
  def suspend
    params.require([:transaction_id])
    return unless check_authorization()
    transaction = $cfdp_user.suspend(params)
    if transaction
      if transaction.state == "SUSPENDED"
        render json: transaction.id
      else
        render json: nil
      end
    else
      render :json => { :status => 'error', :message => "Transaction #{params[:transaction_id]} not found" }.as_json(), :status => 404
    end
  rescue ActionController::ParameterMissing => error
    render :json => { :status => 'error', :message => error.message }.as_json(), :status => 400
  rescue => error
    render :json => { :status => 'error', :message => "#{error.message}\n#{error.backtrace.join("\n")}" }.as_json(), :status => 500
  end

  # Resume.request (transaction ID)
  def resume
    params.require([:transaction_id])
    return unless check_authorization()
    transaction = $cfdp_user.resume(params)
    if transaction
      if transaction.state == "ACTIVE"
        render json: transaction.id
      else
        render json: nil
      end
    else
      render :json => { :status => 'error', :message => "Transaction #{params[:transaction_id]} not found" }.as_json(), :status => 404
    end
  rescue ActionController::ParameterMissing => error
    render :json => { :status => 'error', :message => error.message }.as_json(), :status => 400
  rescue => error
    render :json => { :status => 'error', :message => "#{error.message}\n#{error.backtrace.join("\n")}" }.as_json(), :status => 500
  end

  # Report.request (transaction ID)
  def report
    params.require([:transaction_id])
    return unless check_authorization()
    transaction = $cfdp_user.report(params)
    if transaction
      render json: transaction.id
    else
      render :json => { :status => 'error', :message => "Transaction #{params[:transaction_id]} not found" }.as_json(), :status => 404
    end
  rescue ActionController::ParameterMissing => error
    render :json => { :status => 'error', :message => error.message }.as_json(), :status => 400
  rescue => error
    render :json => { :status => 'error', :message => "#{error.message}\n#{error.backtrace.join("\n")}" }.as_json(), :status => 500
  end

  def directory_listing
    params.require([:remote_entity_id, :directory_name, :directory_file_name])
    return unless check_authorization()
    transaction = $cfdp_user.start_directory_listing(params)
    render json: transaction.id
  rescue ActionController::ParameterMissing => error
    render :json => { :status => 'error', :message => error.message }.as_json(), :status => 400
  rescue => error
    render :json => { :status => 'error', :message => "#{error.message}\n#{error.backtrace.join("\n")}" }.as_json(), :status => 500
  end

  def subscribe
    return unless check_authorization()
    result = CfdpTopic.subscribe_indications
    render json: result.as_json()
  rescue => error
    render :json => { :status => 'error', :message => "#{error.message}\n#{error.backtrace.join("\n")}" }.as_json(), :status => 500
  end

  # Transaction.indication (transaction ID)
  # EOF-Sent.indication (transaction ID)
  # Transaction-Finished.indication (transaction ID,
  #    [filestore responses],
  #    [status report],
  #    condition code,
  #    file status,
  #    delivery code)
  # Metadata-Recv.indication (transaction ID,
  #    source CFDP entity ID,
  #    [file size],
  #    [source file name],
  #    [destination file name],
  #    [messages to user])
  # File-Segment-Recv.indication (transaction ID,
  #   offset,
  #   length,
  #   [record continuation state,
  #   length of segment metadata,
  #   segment metadata])
  # Suspended.indication (transaction ID,
  #    condition code)
  # Resumed.indication (transaction ID,
  #    progress)
  # Report.indication (transaction ID,
  #    status report)
  # Fault.indication (transaction ID,
  #    condition code,
  #    progress)
  # Abandoned.indication (transaction ID,
  #    condition code,
  #    progress)
  # EOF-Recv.indication (transaction ID)
  def indications
    return unless check_authorization()
    result = CfdpTopic.read_indications(transaction_id: params[:transaction_id], continuation: params[:continuation], limit: params[:limit])
    render json: result.as_json()
  rescue => error
    render :json => { :status => 'error', :message => "#{error.message}\n#{error.backtrace.join("\n")}" }.as_json(), :status => 500
  end

  def transactions
    return unless check_authorization()
    active = false
    active = true if OpenC3::ConfigParser.handle_true_false_nil(params[:active])
    result = []
    transactions = CfdpMib.transactions.dup
    transactions.each do |t_id, t|
      if not active or t.transaction_status == "ACTIVE"
        result << t
      end
    end
    result = result.sort {|a, b| a.id <=> b.id}
    render json: result.as_json()
  rescue => error
    render :json => { :status => 'error', :message => "#{error.message}\n#{error.backtrace.join("\n")}" }.as_json(), :status => 500
  end

  # Entity and file storage configuration used by the CFDP tool
  # file and info read local storage and configuration so they always authorize against
  # the source entity, whatever remote_entity_id or destination_entity_id is passed.
  def info
    return unless check_authorization(entity_id: CfdpMib.source_entity_id)
    bucket = CfdpMib.bucket
    bucket_explorer_root = nil
    if bucket
      # Bucket Explorer names buckets by their OPENC3_<NAME>_BUCKET environment variable
      ENV.each do |key, value|
        match = key.match(/^OPENC3_(.+)_BUCKET$/)
        if match and value == bucket
          bucket_explorer_root = match[1].downcase
          break
        end
      end
    end
    render json: {
      source_entity_id: CfdpMib.source_entity_id,
      remote_entity_ids: CfdpMib.entities.keys.reject { |id| id == CfdpMib.source_entity_id }.sort,
      root_path: CfdpMib.root_path,
      bucket: bucket,
      bucket_explorer_root: bucket_explorer_root,
    }
  rescue => error
    render :json => { :status => 'error', :message => "#{error.message}\n#{error.backtrace.join("\n")}" }.as_json(), :status => 500
  end

  # Contents of a file relative to the CFDP root path, e.g. a received directory listing.
  # Pass max_bytes to get a 413 (with the size) instead of a larger file.
  # The file is sent as raw bytes: CFDP doesn't define a directory listing format, so a
  # listing from another implementation may be any text or binary.
  def file
    params.require(:name)
    if params[:max_bytes] and params[:max_bytes].to_s !~ /\A\d+\z/
      render :json => { :status => 'error', :message => "max_bytes must be a non-negative integer" }.as_json(), :status => 400
      return
    end
    return unless check_authorization(entity_id: CfdpMib.source_entity_id)
    unless within_root_path?(params[:name])
      render :json => { :status => 'error', :message => "File must be within the CFDP root path" }.as_json(), :status => 400
      return
    end
    size = CfdpMib.file_size(params[:name])
    unless size
      render :json => { :status => 'error', :message => "File #{params[:name]} not found" }.as_json(), :status => 404
      return
    end
    # Base 10 so a leading 0 isn't read as octal
    max_bytes = Integer(params[:max_bytes].to_s, 10) if params[:max_bytes]
    if max_bytes and size > max_bytes
      render :json => { :status => 'error', :message => "File #{params[:name]} is #{size} bytes", :size => size }.as_json(), :status => 413
      return
    end
    file = CfdpMib.get_source_file(params[:name])
    unless file
      render :json => { :status => 'error', :message => "File #{params[:name]} not found" }.as_json(), :status => 404
      return
    end
    begin
      file.rewind
      contents = (max_bytes ? file.read(max_bytes + 1) : file.read) || ''
      # The file may have grown or been replaced since the size check.
      if max_bytes and contents.bytesize > max_bytes
        size = [file.size, contents.bytesize].max
        render :json => { :status => 'error', :message => "File #{params[:name]} is #{size} bytes", :size => size }.as_json(), :status => 413
        return
      end
    ensure
      CfdpMib.complete_source_file(file)
    end
    send_data contents, filename: File.basename(params[:name]), type: 'application/octet-stream', disposition: 'inline'
  rescue ActionController::ParameterMissing => error
    render :json => { :status => 'error', :message => error.message }.as_json(), :status => 400
  rescue => error
    render :json => { :status => 'error', :message => "#{error.message}\n#{error.backtrace.join("\n")}" }.as_json(), :status => 500
  end

  # private

  # Whether a file name relative to the CFDP root path stays within it. Local
  # symlinks are resolved so a link can't point outside the root path.
  def within_root_path?(name)
    root_path = File.absolute_path(CfdpMib.root_path)
    root_path = File.realpath(root_path) if !CfdpMib.bucket and File.exist?(root_path)
    full_path = File.join(root_path, name)
    unless CfdpMib.bucket
      full_path = File.realpath(full_path) if File.exist?(full_path)
    end
    full_path = File.absolute_path(full_path)
    full_path == root_path or full_path.start_with?(File.join(root_path, ''))
  end

  # Pass entity_id to authorize against that entity instead of the one the params select
  def check_authorization(entity_id: nil)
    cmd_entity_id = nil
    cmd_entity = nil

    if entity_id
      cmd_entity_id = entity_id
      cmd_entity = CfdpMib.entity(cmd_entity_id)
    elsif params[:remote_entity_id]
      if params[:remote_entity_id].to_i.to_s != params[:remote_entity_id].to_s
        render :json => { :status => 'error', :message => "remote_entity_id must be numeric" }.as_json(), :status => 400
        return false
      end
      cmd_entity_id = Integer(params[:remote_entity_id])
      cmd_entity = CfdpMib.entity(cmd_entity_id)
    elsif params[:destination_entity_id]
      if params[:destination_entity_id].to_i.to_s != params[:destination_entity_id].to_s
        render :json => { :status => 'error', :message => "destination_entity_id must be numeric" }.as_json(), :status => 400
        return
      end
      cmd_entity_id = Integer(params[:destination_entity_id])
      cmd_entity = CfdpMib.entity(cmd_entity_id)
    else
      cmd_entity_id = CfdpMib.source_entity_id
      cmd_entity = CfdpMib.entity(cmd_entity_id)
    end

    if cmd_entity
      target_name, packet_name, item_name = cmd_entity["cmd_info"]
      unless target_name and packet_name and item_name
        tlm_packets = cmd_entity["tlm_info"]
        tlm_packets ||= []
        target_name, packet_name, item_name = tlm_packets[0]
      end
      if target_name and packet_name and item_name
        # Caller must be able to send this command
        return false unless authorization('cmd', target_name: target_name, packet_name: packet_name)
      else
        render :json => { :status => 'error', :message => "info not configured for entity: #{cmd_entity_id}" }.as_json(), :status => 400
        return false
      end
    else
      render :json => { :status => 'error', :message => "Unknown entity: #{cmd_entity_id}" }.as_json(), :status => 400
      return false
    end

    # Authorized
    return true
  end

end
