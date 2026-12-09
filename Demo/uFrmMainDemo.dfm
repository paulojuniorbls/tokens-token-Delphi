object FrmMainDemo: TFrmMainDemo
  Left = 0
  Top = 0
  Caption = 
    'TokensToken Integra IA - Demo Chat LLM + Firebird + API HTTP [De' +
    'bug]'
  ClientHeight = 680
  ClientWidth = 1020
  Color = clBtnFace
  Font.Charset = DEFAULT_CHARSET
  Font.Color = clWindowText
  Font.Height = -12
  Font.Name = 'Segoe UI'
  Font.Style = []
  Position = poScreenCenter
  OnCloseQuery = FormCloseQuery
  OnCreate = FormCreate
  OnDestroy = FormDestroy
  TextHeight = 15
  object pnlTop: TPanel
    Left = 0
    Top = 0
    Width = 1020
    Height = 168
    Align = alTop
    BevelOuter = bvNone
    TabOrder = 0
    ExplicitWidth = 1018
    DesignSize = (
      1020
      168)
    object lblApiKey: TLabel
      Left = 12
      Top = 15
      Width = 87
      Height = 15
      Caption = 'API Key (Bearer):'
    end
    object lblModel: TLabel
      Left = 432
      Top = 15
      Width = 44
      Height = 15
      Caption = 'Modelo:'
    end
    object lblBanco: TLabel
      Left = 12
      Top = 51
      Width = 36
      Height = 15
      Caption = 'Banco:'
    end
    object lblDbUser: TLabel
      Left = 432
      Top = 51
      Width = 26
      Height = 15
      Caption = 'User:'
    end
    object lblDbPass: TLabel
      Left = 560
      Top = 51
      Width = 26
      Height = 15
      Caption = 'Pass:'
    end
    object lblMaxRows: TLabel
      Left = 888
      Top = 51
      Width = 52
      Height = 15
      Hint = 'Limite m'#225'ximo de registros por consulta/p'#225'gina (MaxQueryRows)'
      Caption = 'M'#225'x. Reg:'
      ParentShowHint = False
      ShowHint = True
    end
    object lblPortaHttp: TLabel
      Left = 12
      Top = 87
      Width = 62
      Height = 15
      Caption = 'Porta HTTP:'
    end
    object lblEndpointUrl: TLabel
      Left = 394
      Top = 87
      Width = 66
      Height = 15
      Caption = 'URL Externa:'
    end
    object lblPergunta: TLabel
      Left = 12
      Top = 127
      Width = 51
      Height = 15
      Caption = 'Pergunta:'
    end
    object edtApiKey: TEdit
      Left = 108
      Top = 12
      Width = 310
      Height = 23
      TabOrder = 0
      Text = 'sua-chave-do-painel'
      TextHint = 'Informe sua TOKENS_TOKEN_KEY...'
      OnChange = ConfigControlChange
      OnExit = ConfigFieldExit
    end
    object cbxModel: TComboBox
      Left = 482
      Top = 12
      Width = 196
      Height = 23
      Style = csDropDownList
      DropDownCount = 16
      ItemIndex = 0
      TabOrder = 1
      Text = 'claude-opus-5.5'
      OnChange = ConfigControlChange
      OnDropDown = cbxModelDropDown
      OnExit = ConfigFieldExit
      OnSelect = cbxModelSelect
      Items.Strings = (
        'claude-opus-5.5')
    end
    object chkStream: TCheckBox
      Left = 692
      Top = 14
      Width = 156
      Height = 19
      Caption = 'Streaming (tempo real)'
      Checked = True
      State = cbChecked
      TabOrder = 2
    end
    object chkDebug: TCheckBox
      Left = 860
      Top = 14
      Width = 148
      Height = 19
      Caption = 'Modo Debug (Logs/SQL)'
      Checked = True
      State = cbChecked
      TabOrder = 3
      OnClick = chkDebugClick
    end
    object cbxTipoBanco: TComboBox
      Left = 108
      Top = 48
      Width = 94
      Height = 23
      Style = csDropDownList
      ItemIndex = 0
      TabOrder = 4
      Text = 'Firebird'
      OnSelect = cbxTipoBancoSelect
      Items.Strings = (
        'Firebird'
        'MySQL'
        'PostgreSQL'
        'SQL Server')
    end
    object edtBanco: TEdit
      Left = 206
      Top = 48
      Width = 212
      Height = 23
      TabOrder = 5
      Text = 'localhost:C:\Caminho\TokensToken.FDB'
      TextHint = 'localhost:C:\Caminho\TokensToken.FDB'
      OnChange = ConfigControlChange
      OnExit = ConfigFieldExit
    end
    object edtDbUser: TEdit
      Left = 468
      Top = 48
      Width = 82
      Height = 23
      TabOrder = 6
      Text = 'SYSDBA'
      OnChange = ConfigControlChange
      OnExit = ConfigFieldExit
    end
    object edtDbPass: TEdit
      Left = 592
      Top = 48
      Width = 86
      Height = 23
      PasswordChar = '*'
      TabOrder = 7
      Text = 'masterkey'
      OnChange = ConfigControlChange
      OnExit = ConfigFieldExit
    end
    object btnTestarBanco: TButton
      Left = 684
      Top = 46
      Width = 82
      Height = 27
      Caption = 'Testar BD'
      TabOrder = 8
      OnClick = btnTestarBancoClick
    end
    object chkUsarBanco: TCheckBox
      Left = 774
      Top = 50
      Width = 110
      Height = 19
      Caption = 'Usar Firebird'
      Checked = True
      State = cbChecked
      TabOrder = 9
      OnClick = ConfigControlChange
    end
    object edtMaxRows: TEdit
      Left = 946
      Top = 48
      Width = 56
      Height = 23
      Hint = 'Limite m'#225'ximo de registros retornados por p'#225'gina (MaxQueryRows)'
      NumbersOnly = True
      ParentShowHint = False
      ShowHint = True
      TabOrder = 18
      Text = '100'
      OnChange = ConfigControlChange
      OnExit = ConfigFieldExit
    end
    object edtPortaHttp: TEdit
      Left = 108
      Top = 84
      Width = 64
      Height = 23
      NumbersOnly = True
      TabOrder = 9
      Text = '8090'
      OnExit = ConfigFieldExit
    end
    object btnToggleHttp: TButton
      Left = 178
      Top = 82
      Width = 88
      Height = 27
      Caption = 'Iniciar API'
      TabOrder = 10
      OnClick = btnToggleHttpClick
    end
    object btnWebLocalhost: TButton
      Left = 272
      Top = 82
      Width = 112
      Height = 27
      Hint = 'Abre janela lado a lado com TEdgeBrowser consultando localhost'
      Caption = 'Web Localhost'
      ParentShowHint = False
      ShowHint = True
      TabOrder = 17
      OnClick = btnWebLocalhostClick
    end
    object edtEndpointUrl: TEdit
      Left = 468
      Top = 84
      Width = 302
      Height = 23
      Anchors = [akLeft, akTop, akRight]
      Color = clBtnFace
      ReadOnly = True
      TabOrder = 11
      Text = 'Servidor HTTP parado'
      ExplicitWidth = 300
    end
    object pnlFirewallStatus: TPanel
      Left = 778
      Top = 83
      Width = 224
      Height = 25
      Cursor = crHandPoint
      Anchors = [akTop, akRight]
      BevelOuter = bvNone
      ParentBackground = False
      ParentShowHint = False
      ShowHint = True
      TabOrder = 16
      OnClick = FirewallStatusClick
      ExplicitLeft = 776
      object lblFirewallStatus: TLabel
        Left = 0
        Top = 0
        Width = 224
        Height = 25
        Cursor = crHandPoint
        Align = alClient
        Alignment = taCenter
        Caption = 'Firewall: verificando...'
        Font.Charset = DEFAULT_CHARSET
        Font.Color = clWindowText
        Font.Height = -11
        Font.Name = 'Segoe UI'
        Font.Style = [fsBold]
        ParentFont = False
        ParentShowHint = False
        ShowHint = True
        Layout = tlCenter
        OnClick = FirewallStatusClick
        ExplicitWidth = 113
        ExplicitHeight = 13
      end
    end
    object edtPergunta: TEdit
      Left = 108
      Top = 124
      Width = 639
      Height = 23
      Anchors = [akLeft, akTop, akRight]
      TabOrder = 12
      TextHint = 
        'Ex: Quantos clientes temos por UF? Quais os 10 primeiros produto' +
        's?'
      OnKeyPress = edtPerguntaKeyPress
      ExplicitWidth = 637
    end
    object btnEnviar: TButton
      Left = 755
      Top = 122
      Width = 85
      Height = 27
      Anchors = [akTop, akRight]
      Caption = 'Enviar'
      TabOrder = 13
      OnClick = btnEnviarClick
      ExplicitLeft = 753
    end
    object btnParar: TButton
      Left = 846
      Top = 122
      Width = 75
      Height = 27
      Anchors = [akTop, akRight]
      Caption = 'Parar'
      Enabled = False
      TabOrder = 14
      OnClick = btnPararClick
      ExplicitLeft = 844
    end
    object btnLimpar: TButton
      Left = 927
      Top = 122
      Width = 75
      Height = 27
      Anchors = [akTop, akRight]
      Caption = 'Limpar'
      TabOrder = 15
      OnClick = btnLimparClick
      ExplicitLeft = 925
    end
  end
  object pnlClient: TPanel
    Left = 0
    Top = 168
    Width = 1020
    Height = 486
    Align = alClient
    BevelOuter = bvNone
    Padding.Left = 12
    Padding.Top = 4
    Padding.Right = 12
    Padding.Bottom = 4
    TabOrder = 1
    ExplicitWidth = 1018
    ExplicitHeight = 478
    object splDebug: TSplitter
      Left = 12
      Top = 237
      Width = 996
      Height = 5
      Cursor = crVSplit
      Align = alBottom
      MinSize = 90
    end
    object mmoResposta: TMemo
      Left = 12
      Top = 4
      Width = 996
      Height = 233
      Align = alClient
      Font.Charset = DEFAULT_CHARSET
      Font.Color = clWindowText
      Font.Height = -13
      Font.Name = 'Segoe UI'
      Font.Style = []
      ParentFont = False
      ReadOnly = True
      ScrollBars = ssVertical
      TabOrder = 0
      ExplicitWidth = 994
      ExplicitHeight = 225
    end
    object pnlDebug: TPanel
      Left = 12
      Top = 242
      Width = 996
      Height = 240
      Align = alBottom
      BevelOuter = bvNone
      TabOrder = 1
      ExplicitTop = 234
      ExplicitWidth = 994
      object pnlDebugHeader: TPanel
        Left = 0
        Top = 0
        Width = 996
        Height = 28
        Align = alTop
        BevelOuter = bvNone
        Padding.Top = 2
        Padding.Bottom = 2
        TabOrder = 0
        ExplicitWidth = 994
        object lblDebugTitle: TLabel
          Left = 0
          Top = 2
          Width = 806
          Height = 24
          Align = alClient
          Caption = 
            'CONSOLE DE DEBUG (Pensamento '#8226' Tools '#8226' SQL Banco '#8226' Erros do Sist' +
            'ema)'
          Font.Charset = DEFAULT_CHARSET
          Font.Color = clWindowText
          Font.Height = -12
          Font.Name = 'Segoe UI'
          Font.Style = [fsBold]
          ParentFont = False
          Layout = tlCenter
          ExplicitWidth = 416
          ExplicitHeight = 15
        end
        object btnCopiarDebug: TButton
          Left = 806
          Top = 2
          Width = 95
          Height = 24
          Align = alRight
          Caption = 'Copiar Debug'
          TabOrder = 0
          OnClick = btnCopiarDebugClick
          ExplicitLeft = 804
        end
        object btnLimparDebug: TButton
          Left = 901
          Top = 2
          Width = 95
          Height = 24
          Align = alRight
          Caption = 'Limpar Debug'
          TabOrder = 1
          OnClick = btnLimparDebugClick
          ExplicitLeft = 899
        end
      end
      object mmoDebug: TMemo
        Left = 0
        Top = 28
        Width = 996
        Height = 212
        Align = alClient
        Color = 1973790
        Font.Charset = DEFAULT_CHARSET
        Font.Color = 14737632
        Font.Height = -12
        Font.Name = 'Consolas'
        Font.Style = []
        ParentFont = False
        ReadOnly = True
        ScrollBars = ssVertical
        TabOrder = 1
        ExplicitWidth = 994
      end
    end
  end
  object pnlStatus: TPanel
    Left = 0
    Top = 654
    Width = 1020
    Height = 26
    Align = alBottom
    BevelOuter = bvNone
    Padding.Left = 12
    Padding.Right = 12
    TabOrder = 2
    ExplicitTop = 646
    ExplicitWidth = 1018
    object lblStatus: TLabel
      Left = 12
      Top = 0
      Width = 996
      Height = 26
      Align = alClient
      Caption = 'Pronto.'
      Layout = tlCenter
      ExplicitWidth = 39
      ExplicitHeight = 15
    end
  end
  object trayIcon: TTrayIcon
    Hint = 'TokensToken Integra IA'
    BalloonTitle = 'TokensToken Integra IA'
    BalloonFlags = bfInfo
    PopupMenu = pmTray
    OnBalloonClick = trayIconDblClick
    OnDblClick = trayIconDblClick
    Left = 928
    Top = 44
  end
  object pmTray: TPopupMenu
    Left = 968
    Top = 44
    object miRestaurar: TMenuItem
      Caption = 'Abrir TokensToken Integra IA'
      Default = True
      OnClick = miRestaurarClick
    end
    object miAbrirWebLocalhost: TMenuItem
      Caption = 'Abrir Cliente Web (Localhost)'
      OnClick = btnWebLocalhostClick
    end
    object miAlternarApiTray: TMenuItem
      Caption = 'Parar API HTTP'
      OnClick = btnToggleHttpClick
    end
    object miSepTray: TMenuItem
      Caption = '-'
    end
    object miPararESair: TMenuItem
      Caption = 'Parar API e Encerrar'
      OnClick = miPararESairClick
    end
  end
end
