# frozen_string_literal: true

Rails.application.routes.draw do
  post 'enqueue', to: 'demo#enqueue'
  get 'ping', to: 'demo#ping'
  get '_stats', to: 'demo#stats'
end
