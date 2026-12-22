Feature: /cli WebSocket endpoint
  Handler-level tests for isaac.cli-server.ws/handler. Auth is enforced by
  isaac-http before the handler runs; not asserted here.

  # isaac-dqy9 removed every subprocess scenario: the handler no longer spawns
  # anything, so the isaac-895i scenarios (cat, sh -c 'exit 3', "the spawned
  # command is always the isaac launcher"), the isaac-4tn1 subprocess grace
  # window, the isaac-iouj spawn-stub logging scenario, the five "spawn
  # command" batch scenarios, and the transitional "not yet marked hosted"
  # scenario are gone with the recording-spawn-stub steps. Their contracts are
  # carried by the embedded scenarios below (streaming duplex, containment,
  # grace window, reattach, logging) and, end to end, by isaac-cli-proxy
  # features/integration.feature.

  # The fixture commands are registered in the live CLI registry by the Given
  # (fx-echo, fx-print, fx-read, fx-multi, fx-exit, fx-throw, fx-block,
  # fx-local). Every command is embedded; fx-local is :local-only.

  Scenario: a hosted command streams stdin to stdout before it exits (isaac-qvhy)
    Given the cli-server handler with the fixture commands registered
    When a /cli client sends start with argv ["fx-echo"]
    And the /cli client sends stdin "hello pipe"
    Then the handler sends frames:
      | type   | data              | code |
      | stdout | #".*hello pipe.*" |      |
    When the /cli client sends stdin-close
    Then the handler sends frames:
      | type | data | code |
      | exit |      | 0    |

  Scenario: a hosted command that calls exit is contained — the server keeps serving (isaac-qvhy)
    Given the cli-server handler with the fixture commands registered
    When a /cli client sends start with argv ["fx-exit","3"]
    Then the handler sends frames:
      | type | data | code |
      | exit |      | 3    |
    Given the cli-server handler with the fixture commands registered
    When a /cli client sends start with argv ["fx-print","alive"]
    Then the handler sends frames:
      | type   | data         | code |
      | stdout | #".*alive.*" |      |
      | exit   |              | 0    |

  Scenario: a hosted command that throws frames the message on stderr and exits 1 (isaac-qvhy)
    Given the cli-server handler with the fixture commands registered
    When a /cli client sends start with argv ["fx-throw","boom"]
    Then the handler sends frames:
      | type   | data        | code |
      | stderr | #".*boom.*" |      |
      | exit   |             | 1    |

  # fx-config prints the value at its argument's key in the :config its run-fn
  # receives, or "nil".
  Scenario: a hosted command receives the server's live config, as a local run does (isaac-y3go)
    Given the cli-server handler with the fixture commands registered
    And the server's live config is:
      """
      {:tz "America/Chicago"}
      """
    When a /cli client sends start with argv ["fx-config","tz"]
    Then the handler sends frames:
      | type   | data                   | code |
      | stdout | #".*America/Chicago.*" |      |
      | exit   |                        | 0    |

  Scenario: a hosted command leaves the server's process state untouched (isaac-qvhy)
    Given the cli-server handler with the fixture commands registered
    And the server process state is snapshotted
    When a /cli client sends start with argv ["fx-print","hi"]
    Then the handler sends frames:
      | type | data | code |
      | exit |      | 0    |
    And the server process state is unchanged

  Scenario: a local-only command is refused over the pipe (isaac-qvhy)
    Given the cli-server handler with the fixture commands registered
    When a /cli client sends start with argv ["fx-local"]
    Then the handler sends frames:
      | type   | data                     | code |
      | stderr | #".*run this on the host.*" |   |
      | exit   |                          | 2    |

  Scenario: a --root that is not the server's root is refused (isaac-qvhy)
    Given the cli-server handler with the fixture commands registered
    When a /cli client sends start with argv ["--root","/somewhere/else","fx-print","hi"]
    Then the handler sends frames:
      | type   | data          | code |
      | stderr | #".*--root.*" |      |
      | exit   |               | 2    |

  Scenario: a dropped socket keeps the hosted command alive for the grace window, then cancels it (isaac-qvhy)
    fx-block parks on block-until-cancelled! and its shutdown fn records that it ran.
    Given the cli-server handler with the fixture commands registered and grace window 200 ms
    When a /cli client sends start with argv ["fx-block"]
    And the /cli client disconnects
    Then the hosted command is still running
    When the grace window elapses
    Then the hosted command is no longer running
    And the hosted command's shutdown fn ran

  Scenario: a reattached client receives frames buffered while detached (isaac-qvhy)
    Given the cli-server handler with the fixture commands registered and grace window 200 ms
    When a /cli client sends start with argv ["fx-echo"]
    And the /cli client disconnects
    And the /cli client sends stdin "while away"
    And a /cli client sends attach with the issued stream-id
    Then the handler sends frames:
      | type   | data              | code |
      | stdout | #".*while away.*" |      |

  @wip
  Scenario: a reattach to a command that has printed nothing is acknowledged at once
    The client holds what it wrote while detached until it knows the attach
    worked; without the ack it would wait for the command's next output.
    Given the cli-server handler with the fixture commands registered and grace window 200 ms
    When a /cli client sends start with argv ["fx-block"]
    And the /cli client disconnects
    And a /cli client sends attach with the issued stream-id
    Then the handler sends frames:
      | type       | data | code |
      | attach-ack |      |      |
    When the /cli client disconnects
    And the grace window elapses
    Then the hosted command is no longer running

  @wip
  Scenario: the attach-ack comes before the frames buffered while detached
    Given the cli-server handler with the fixture commands registered and grace window 200 ms
    When a /cli client sends start with argv ["fx-echo"]
    And the /cli client disconnects
    And the /cli client sends stdin "while away"
    And a /cli client sends attach with the issued stream-id
    Then the handler sends frames:
      | type       | data              | code |
      | attach-ack |                   |      |
      | stdout     | #".*while away.*" |      |

  @wip
  Scenario: the grace window comes from config and start-ack advertises it
    isaac remote retries every 250 ms for the advertised window, so a
    reattach after a drop longer than the old 2 s still finds the command.
    Given the cli-server handler with the fixture commands registered
    And the server's live config is:
      """
      {:cli-server {:grace-ms 7000}}
      """
    When a /cli client sends start with argv ["fx-block"]
    Then the handler sends frames:
      | type      | grace-ms |
      | start-ack | 7000     |
    When the /cli client disconnects
    Then the server holds the detached command for 7000 ms
    When the grace window elapses
    Then the hosted command is no longer running

  @wip
  Scenario: attach-ack advertises the grace window in force when the client reattaches
    A grace change made while the command runs reaches the running isaac remote
    at its next reattach, so its retry window for the next drop matches the
    server's. An older isaac remote ignores the extra field.
    Given the cli-server handler with the fixture commands registered
    And the server's live config is:
      """
      {:cli-server {:grace-ms 7000}}
      """
    When a /cli client sends start with argv ["fx-block"]
    And the server's live config changes to:
      """
      {:cli-server {:grace-ms 3000}}
      """
    And the /cli client disconnects
    And a /cli client sends attach with the issued stream-id
    Then the handler sends frames:
      | type       | grace-ms |
      | start-ack  | 7000     |
      | attach-ack | 3000     |
    When the /cli client disconnects
    And the grace window elapses
    Then the hosted command is no longer running

  @wip
  Scenario: with no grace configured a detached command is held for 30 s
    Given the cli-server handler with the fixture commands registered
    And the server's live config is:
      """
      {}
      """
    When a /cli client sends start with argv ["fx-block"]
    And the /cli client disconnects
    Then the server holds the detached command for 30000 ms
    When the grace window elapses
    Then the hosted command is no longer running

  @wip
  Scenario: a grace change reaches a command that is already running
    The window is read when the socket drops, not when the command starts.
    Given the cli-server handler with the fixture commands registered
    And the server's live config is:
      """
      {:cli-server {:grace-ms 7000}}
      """
    When a /cli client sends start with argv ["fx-block"]
    And the server's live config changes to:
      """
      {:cli-server {:grace-ms 3000}}
      """
    And the /cli client disconnects
    Then the server holds the detached command for 3000 ms
    When the grace window elapses
    Then the hosted command is no longer running

  @wip
  Scenario: a zero grace window cancels the command as soon as its socket drops
    Given the cli-server handler with the fixture commands registered
    And the server's live config is:
      """
      {:cli-server {:grace-ms 0}}
      """
    When a /cli client sends start with argv ["fx-block"]
    And the hosted command has started
    And the /cli client disconnects
    Then the hosted command is no longer running
    And the hosted command's shutdown fn ran

  @wip
  Scenario: a negative grace window is treated as zero
    Given the cli-server handler with the fixture commands registered
    And the server's live config is:
      """
      {:cli-server {:grace-ms -5000}}
      """
    When a /cli client sends start with argv ["fx-block"]
    And the hosted command has started
    And the /cli client disconnects
    Then the hosted command is no longer running

  @wip
  Scenario: past the detached-stream cap the oldest detached command is cancelled
    A long grace window must not let abandoned commands pile up.
    Given the cli-server handler with the fixture commands registered
    And the server's live config is:
      """
      {:cli-server {:max-detached 2}}
      """
    When 3 more /cli clients each send start with argv ["fx-block"] and disconnect, one after another
    Then only the command of client 1 was cancelled for the detached limit
    And the cli log has entries matching:
      | level | event                 | reason          |
      | :info | :cli/command-finished | :detached-limit |
    When the grace window elapses
    Then the hosted command is no longer running

  @wip
  Scenario: an attached command does not count toward the detached-stream cap
    Given the cli-server handler with the fixture commands registered
    And the server's live config is:
      """
      {:cli-server {:max-detached 1}}
      """
    When a /cli client sends start with argv ["fx-block"]
    And 1 more /cli clients each send start with argv ["fx-block"] and disconnect, one after another
    Then no command was cancelled for the detached limit

  @wip
  Scenario: a cancelled command's last output leaves no stream entry behind
    A cancelled command prints its InterruptedException on the way out. When
    that lands after the stream is gone it must not bring the stream back.
    Given the cli-server handler with the fixture commands registered and grace window 200 ms
    When a /cli client sends start with argv ["fx-late"]
    And the hosted command has started
    And the /cli client disconnects
    And the grace window elapses
    Then the command's output after its cancel leaves no stream entry behind
    And the hosted command is no longer running

  Scenario: a hosted command is logged with argv, timing, and exit code (isaac-qvhy)
    Given the cli-server handler with the fixture commands registered
    When a /cli client sends start with argv ["fx-exit","7"]
    Then the cli log has entries matching:
      | level | event                | argv            | stream-id |
      | :info | :cli/command-started | ["fx-exit" "7"] | #*        |
    And the cli log has entries matching:
      | level | event                 | code | duration-ms | stream-id |
      | :info | :cli/command-finished | 7    | #*          | #*        |

  Scenario: every command over the pipe is logged as hosted (isaac-dqy9)
    Nothing spawns any more, so :cli/command-started carries hosted true for
    every command. isaac-cli-proxy asserts the same key against a real server.
    Given the cli-server handler with the fixture commands registered
    When a /cli client sends start with argv ["fx-print","hi"]
    Then the cli log has entries matching:
      | level | event                | argv             | hosted |
      | :info | :cli/command-started | ["fx-print" "hi"] | true   |

  # --- stale basis: the server, not the client, knows its classpath is behind --
  # Basis = foundation version + module SHAs (isaac-tki3 :basis). Config mtimes
  # are exempt (hot-reloaded). Read-only commands still run; anything else is
  # refused until restart. fx-read is a fixture command marked :read-only.

  Scenario: a server whose module basis is stale refuses a mutating command with restart pending
    Given the cli-server handler with the fixture commands registered
    And the server's loaded module basis is behind the on-disk basis
    When a /cli client sends start with argv ["fx-print","hi"]
    Then the handler sends frames:
      | type   | data                     | code |
      | stderr | #".*restart pending.*"   |      |
      | exit   |                          | 75   |
    And the cli log has entries matching:
      | level | event                       | argv           |
      | :warn | :cli/refused-stale-basis    | ["fx-print" "hi"] |

  Scenario: a server whose module basis is stale still runs a read-only command
    Given the cli-server handler with the fixture commands registered
    And the server's loaded module basis is behind the on-disk basis
    When a /cli client sends start with argv ["fx-read"]
    Then the handler sends frames:
      | type   | data          | code |
      | stdout | #".*read ok.*" |     |
      | exit   |               | 0    |

  Scenario: read-only is per subcommand when the manifest lists subcommands
    fx-multi is :read-only #{"list"}: "list" runs, "set" is refused.
    Given the cli-server handler with the fixture commands registered
    And the server's loaded module basis is behind the on-disk basis
    When a /cli client sends start with argv ["fx-multi","list"]
    Then the handler sends frames:
      | type | data | code |
      | exit |      | 0    |
    Given the cli-server handler with the fixture commands registered
    And the server's loaded module basis is behind the on-disk basis
    When a /cli client sends start with argv ["fx-multi","set"]
    Then the handler sends frames:
      | type | data | code |
      | exit |      | 75   |

  Scenario: a current basis runs everything
    Given the cli-server handler with the fixture commands registered
    When a /cli client sends start with argv ["fx-multi","set"]
    Then the handler sends frames:
      | type | data | code |
      | exit |      | 0    |

  # --- isaac-jvzn: a token's cli scopes name commands, not read vs write.
  # :cli and :* run every hosted command. :cli/<command> runs that command.
  # :cli/read is not a scope. Empty argv is usage, not a command.
  # fx-echo reads until stdin closes.

  Scenario: a principal holding only one command scope runs that command (isaac-jvzn)
    Given the cli-server handler with the fixture commands registered
    And the /cli client is principal "quill" with scopes "cli/fx-print"
    When a /cli client sends start with argv ["fx-print","painted"]
    Then the handler sends frames:
      | type   | data           | code |
      | stdout | #".*painted.*" |      |
      | exit   |                | 0    |
    And the cli log has entries matching:
      | level | event                | principal | argv                     |
      | :info | :cli/command-started | quill     | ["fx-print" "painted"]   |

  Scenario: a principal holding only one command scope is refused a different command before it runs (isaac-jvzn)
    Given the cli-server handler with the fixture commands registered
    And the /cli client is principal "quill" with scopes "cli/fx-print"
    When a /cli client sends start with argv ["fx-echo"]
    Then the handler sends frames:
      | type   | data               | code |
      | stderr | #".*cli/fx-echo.*" |      |
      | exit   |                    | 77   |
    And the hosted command is no longer running
    And the cli log has entries matching:
      | level | event              | principal | argv        |
      | :warn | :cli/refused-scope | quill     | ["fx-echo"] |

  Scenario: a principal holding cli runs a command a narrow token cannot (isaac-jvzn)
    Given the cli-server handler with the fixture commands registered
    And the /cli client is principal "helm" with scopes "cli"
    When a /cli client sends start with argv ["fx-echo"]
    And the /cli client sends stdin-close
    Then the handler sends frames:
      | type | data | code |
      | exit |      | 0    |
    And the cli log has entries matching:
      | level | event                | principal | argv        |
      | :info | :cli/command-started | helm      | ["fx-echo"] |

  Scenario: a principal holding every scope runs a hosted command (isaac-jvzn)
    Given the cli-server handler with the fixture commands registered
    And the /cli client is principal "skipper" with scopes "*"
    When a /cli client sends start with argv ["fx-echo"]
    And the /cli client sends stdin-close
    Then the handler sends frames:
      | type | data | code |
      | exit |      | 0    |

  Scenario: a principal holding cli is still refused a local-only command (isaac-jvzn)
    Given the cli-server handler with the fixture commands registered
    And the /cli client is principal "helm" with scopes "cli"
    When a /cli client sends start with argv ["fx-local"]
    Then the handler sends frames:
      | type   | data                        | code |
      | stderr | #".*run this on the host.*" |      |
      | exit   |                             | 2    |

  Scenario: a principal holding only one command scope may ask for usage (isaac-jvzn)
    Given the cli-server handler with the fixture commands registered
    And the /cli client is principal "quill" with scopes "cli/fx-print"
    When a /cli client sends start with argv []
    Then the handler sends frames:
      | type   | data         | code |
      | stdout | #".*Usage.*" |      |
      | exit   |              | 0    |
