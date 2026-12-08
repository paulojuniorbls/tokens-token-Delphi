object FrmWebLocalhostDemo: TFrmWebLocalhostDemo
  Left = 0
  Top = 0
  Caption = 'Cliente Web Localhost (TEdgeBrowser) - TokensToken Integra IA'
  ClientHeight = 680
  ClientWidth = 760
  Color = clBtnFace
  Font.Charset = DEFAULT_CHARSET
  Font.Color = clWindowText
  Font.Height = -12
  Font.Name = 'Segoe UI'
  Font.Style = []
  Position = poDesigned
  OnClose = FormClose
  OnCreate = FormCreate
  OnDestroy = FormDestroy
  OnShow = FormShow
  TextHeight = 15
  object pnlToolbar: TPanel
    Left = 0
    Top = 0
    Width = 760
    Height = 38
    Align = alTop
    BevelOuter = bvNone
    Color = clWindow
    ParentBackground = False
    TabOrder = 0
    DesignSize = (
      760
      38)
    object bvlToolbarBottom: TBevel
      Left = 0
      Top = 36
      Width = 760
      Height = 2
      Align = alBottom
      Shape = bsBottomLine
    end
    object lblEndpointInfo: TLabel
      Left = 12
      Top = 10
      Width = 285
      Height = 15
      Caption = 'Navegador conectado em: http://127.0.0.1:8090'
      Font.Charset = DEFAULT_CHARSET
      Font.Color = clWindowText
      Font.Height = -12
      Font.Name = 'Segoe UI'
      Font.Style = [fsBold]
      ParentFont = False
    end
    object btnAlignSideBySide: TButton
      Left = 516
      Top = 5
      Width = 138
      Height = 26
      Anchors = [akTop, akRight]
      Caption = 'Alinhar Lado a Lado'
      TabOrder = 0
      OnClick = btnAlignSideBySideClick
    end
    object btnReloadPage: TButton
      Left = 660
      Top = 5
      Width = 88
      Height = 26
      Anchors = [akTop, akRight]
      Caption = 'Recarregar'
      TabOrder = 1
      OnClick = btnReloadPageClick
    end
  end
  object pnlFallback: TPanel
    Left = 0
    Top = 38
    Width = 760
    Height = 642
    Align = alClient
    BevelOuter = bvNone
    Color = clWhite
    ParentBackground = False
    TabOrder = 1
    Visible = False
    object lblFallbackMessage: TLabel
      Left = 32
      Top = 32
      Width = 696
      Height = 160
      Align = alClient
      Alignment = taCenter
      AutoSize = False
      Caption = 'Inicializando Microsoft Edge WebView2...'
      Layout = tlCenter
      WordWrap = True
    end
  end
  object EdgeBrowser: TEdgeBrowser
    Left = 0
    Top = 38
    Width = 760
    Height = 642
    Align = alClient
    TabOrder = 2
    OnCreateWebViewCompleted = EdgeBrowserCreateWebViewCompleted
  end
end
