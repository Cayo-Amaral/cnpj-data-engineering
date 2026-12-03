def check_dependencies():

    try:
        import pandas
        print(f'Pandas is installed. Version: {pandas.__version__}')

    except ImportError:
        print(f'Pandas is not installed. Error: {ImportError}')
        raise