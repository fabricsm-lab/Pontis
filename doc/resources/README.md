# Common Integration Framework & Pontis – LLD resources

## diagrams/  (Graphviz .dot, Mermaid .mmd, with PNG and SVG exports)
| Source            | LLD figure                                          |
|-------------------|-----------------------------------------------------|
| architecture.dot  | Reference architecture                   |
| ecc_state.dot     | ECC output record states                 |
| erd.mmd           | CIF data model                           |
| mapping_chain.dot | Mapping chain                            |
| tx_state.dot      | Transaction states                       |
| seq_async.mmd     | Outbound asynchronous message           |
| seq_sync.mmd      | Outbound synchronous message            |
| seq_inbound.mmd   | 2.7.3 – Inbound asynchronous message                |
| seq_inbound_sync.mmd | 2.7.4 – Inbound synchronous message              |
| tmf_architecture.dot | Figure 13 – TMF Template Pack architecture       |

cfg.json = Mermaid theme. Render:
    dot -Tpng -Gdpi=220 architecture.dot -o architecture.png   (same for mapping_chain)
    dot -Tpng -Gdpi=200 ecc_state.dot -o ecc_state.png   (same for tx_state)
    mmdc -i seq_async.mmd -o seq_async.png -b white -c cfg.json -s 2.5 -w 1400
or paste the .mmd text in https://mermaid.live

## mockups/  (HTML + CSS, with PNG)
| Source        | LLD figure                                   |
|---------------|----------------------------------------------|
| console.html  | Integration Console, status overview        |
| profile.html  | Interface profile form                    |
| message.html  | Outbound message, trigger rule, mapping   |
| inbound.html  | Inbound message, identification, key      |
| dryrun.html   | Dry run before activation                 |
| template.html | New message from an integration template |

Edit the HTML in any editor and open it in a browser; screenshot it,
