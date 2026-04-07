     https://aka.ms/PowerShell-Release?tag=v7.6.0

PS C:\Users\It.synoviasupport>  cd D:\Applications\Synovia_Flow
PS D:\Applications\Synovia_Flow>     python scripts\setup_database.py
Traceback (most recent call last):
  File "D:\Applications\Synovia_Flow\scripts\setup_database.py", line 31, in <module>
    main()
    ~~~~^^
  File "D:\Applications\Synovia_Flow\scripts\setup_database.py", line 7, in main
    f"SERVER={os.environ['AZURE_SQL_SERVER']};"
              ~~~~~~~~~~^^^^^^^^^^^^^^^^^^^^
  File "<frozen os>", line 709, in __getitem__
KeyError: 'AZURE_SQL_SERVER'
PS D:\Applications\Synovia_Flow>     python -m flask --app wsgi:app run --port 5000 --debug
