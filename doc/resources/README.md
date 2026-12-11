# CIF ServiceNow Karaf – LLD images

## diagrams/  (Graphviz .dot, Mermaid .mmd, with PNG and SVG)
| Source            | LLD figure                                          |
|-------------------|-----------------------------------------------------|
| architecture.dot  | Figure 1 – Reference architecture                   |
| ecc_state.dot     | Figure 2 – ECC output record states                 |
| erd.mmd           | Figure 3 – CIF data model                           |
| mapping_chain.dot | Figure 4 – Mapping chain                            |
| tx_state.dot      | Figure 5 – Transaction states                       |
| seq_async.mmd     | Figure 10 – Outbound asynchronous message           |
| seq_sync.mmd      | Figure 11 – Outbound synchronous message            |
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
| console.html  | 2.5.11 – Integration Console, status overview        |
| profile.html  | Figure 6 – Interface profile form                    |
| message.html  | Figure 7 – Outbound message, trigger rule, mapping   |
| inbound.html  | Figure 8 – Inbound message, identification, key      |
| dryrun.html   | Figure 9 – Dry run before activation                 |
| template.html | Figure 14 – New message from an integration template |
Edit the HTML in any editor and open it in a browser; screenshot it, or run
    python3 shoot.py  (local Google Chrome, headless, 2x resolution PNG)

To replace a picture in Word: right-click the picture > Change Picture > From a file.
