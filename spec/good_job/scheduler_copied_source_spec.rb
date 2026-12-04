# frozen_string_literal: true

require 'digest'
require 'rails_helper'

# `SchedulerExtension` copies GoodJob's `Scheduler#create_executor` and `#create_task` for fiber pools. These fingerprint
# GoodJob's source of each, so a GoodJob release that changes either fails here until the copy has been checked against
# it and the new fingerprint added.
RSpec.describe GoodJob::Scheduler do
  # SHA256 of each method's source, per GoodJob version whose copy was checked. A later version passes if its source is
  # unchanged from one of these.
  def self.reviewed
    {
      create_executor: {
        '4.23.1' => '237e3bef4045f13e9def95fd15141c1957035fd19f11d70f741b642f5121fe16',
        '4.24.1' => '237e3bef4045f13e9def95fd15141c1957035fd19f11d70f741b642f5121fe16',
      },
      create_task: {
        '4.23.1' => '446d06b2a14e6b12066d1489e0174c3486014955b34d7ac780b5618ab490cdf1',
        '4.24.1' => '446d06b2a14e6b12066d1489e0174c3486014955b34d7ac780b5618ab490cdf1',
      },
    }
  end

  # The source of GoodJob's own method, beneath this gem's prepended override: from its `def` to the `end` indented as
  # far.
  def original_source(name)
    method = described_class.instance_method(name)
    method = method.super_method until method.owner == described_class
    file, line = method.source_location
    lines = File.readlines(file)[(line - 1)..]
    indent = lines.first[/\A */]
    last = lines.index { |source_line| source_line.match?(/\A#{indent}end\b/) }
    lines[0..last].join
  end

  reviewed.each do |name, digests|
    it "has the source of #{name} that SchedulerExtension's copy was checked against" do
      digest = Digest::SHA256.hexdigest(original_source(name))

      expect(digests.values).to include(digest),
                                "GoodJob #{GoodJob::VERSION}'s Scheduler##{name} is #{digest}, not a reviewed " \
                                'fingerprint. Check the copy in SchedulerExtension against it, then add it.'
    end
  end
end
